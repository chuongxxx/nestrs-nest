use super::{ClientProxy, ResponseStream, client_proxy::ClientFuture};
use crate::{
    MqttOptions, PacketMetadata, ReadPacket, RpcException,
    interfaces::mqtt_options::{mqttError, publishProperties, ready, replyTopic, subscribe},
    transformPatternToRoute,
};
use futures_util::stream;
use rumqttc::v5::{
    AsyncClient, Event, EventLoop, Incoming,
    mqttbytes::{QoS, v5::PubAckReason},
};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, timeout_at},
};
use uuid::Uuid;

struct Pending {
    driver: EventLoop,
    _client: AsyncClient,
    shutdown: watch::Receiver<bool>,
    deadline: Instant,
    id: String,
    limit: usize,
    done: bool,
    _permit: OwnedSemaphorePermit,
}
pub struct ClientMqtt {
    options: MqttOptions,
    shutdown: Mutex<watch::Sender<bool>>,
    requests: Arc<Semaphore>,
}
impl ClientMqtt {
    pub fn new(options: MqttOptions) -> Result<Self, RpcException> {
        options.validate()?;
        let requests = Arc::new(Semaphore::new(options.maxInFlight));
        Ok(Self {
            options,
            shutdown: Mutex::new(watch::channel(false).0),
            requests,
        })
    }
    fn encode(&self, packet: ReadPacket) -> Result<Vec<u8>, RpcException> {
        let bytes = serde_json::to_vec(&packet).map_err(|_| RpcException::internal())?;
        if bytes.len() > self.options.maxPayloadBytes {
            return Err(RpcException::new(
                "MQTT packet exceeds the configured size limit",
            ));
        }
        Ok(bytes)
    }
}
impl ClientProxy for ClientMqtt {
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let (_client, mut driver) = self.options.session();
            let mut stopped = self.shutdown.lock().unwrap().subscribe();
            deadline(Instant::now() + self.options.timeout, async {
                tokio::select! {
                    biased;
                    _ = stopped.changed() => Err(disconnected()),
                    result = ready(&mut driver) => result,
                }
            })
            .await
        })
    }
    fn close(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let mut shutdown = self.shutdown.lock().unwrap();
            shutdown.send_replace(true);
            *shutdown = watch::channel(false).0;
            Ok(())
        })
    }
    fn request(
        &self,
        pattern: Value,
        data: Value,
        metadata: PacketMetadata,
    ) -> ClientFuture<'_, ResponseStream> {
        Box::pin(async move {
            let expires = Instant::now() + self.options.timeout;
            let id = Uuid::new_v4().to_string();
            let topic = transformPatternToRoute(&pattern);
            let payload = self.encode(ReadPacket {
                pattern,
                data,
                id: Some(id.clone()),
                metadata: Default::default(),
            })?;
            let mut shutdown = self.shutdown.lock().unwrap().subscribe();
            deadline(expires, async {
                let (client, mut driver) = self.options.session();
                let permit = tokio::select! {
                    biased;
                    _ = shutdown.changed() => return Err(disconnected()),
                    result = async {
                        let permit = self.requests.clone().acquire_owned().await.map_err(|_| disconnected())?;
                        ready(&mut driver).await?;
                        subscribe(&client, &mut driver, vec![replyTopic(&topic)], self.options.qos).await?;
                        client.publish_with_properties(topic, self.options.qos, false, payload, publishProperties(metadata))
                            .await.map_err(mqttError)?;
                        Ok::<_, RpcException>(permit)
                    } => result?,
                };
                Ok(Box::pin(stream::unfold(Pending {
                    driver, _client: client, shutdown, deadline: expires, id, limit: self.options.maxPayloadBytes, done: false, _permit: permit,
                }, nextResponse)) as ResponseStream)
            }).await
        })
    }
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let topic = transformPatternToRoute(&pattern);
            let payload = self.encode(ReadPacket {
                pattern,
                data,
                id: None,
                metadata: Default::default(),
            })?;
            let (client, mut driver) = self.options.session();
            let mut shutdown = self.shutdown.lock().unwrap().subscribe();
            deadline(Instant::now() + self.options.timeout, async {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => Err(disconnected()),
                    result = async {
                        let _permit = self.requests.clone().acquire_owned().await.map_err(|_| disconnected())?;
                        ready(&mut driver).await?;
                        client.publish_with_properties(topic, self.options.qos, false, payload, publishProperties(metadata)).await.map_err(mqttError)?;
                        loop {
                            match driver.poll().await.map_err(mqttError)? {
                                Event::Outgoing(rumqttc::Outgoing::Publish(_)) if self.options.qos == QoS::AtMostOnce => return Ok(()),
                                Event::Incoming(Incoming::PubAck(ack)) => {
                                    return match ack.reason {
                                        PubAckReason::Success | PubAckReason::NoMatchingSubscribers => Ok(()),
                                        _ => Err(RpcException::new("MQTT broker rejected publication")),
                                    };
                                }
                                Event::Incoming(Incoming::PubComp(_)) => return Ok(()),
                                _ => {}
                            }
                        }
                    } => result,
                }
            }).await
        })
    }
}
async fn nextResponse(mut pending: Pending) -> Option<(Result<Value, RpcException>, Pending)> {
    if pending.done {
        return None;
    }
    loop {
        let event = tokio::select! {
            biased;
            _ = pending.shutdown.changed() => Err(disconnected()),
            result = deadline(pending.deadline, async { pending.driver.poll().await.map_err(mqttError) }) => result,
        };
        let message = match event {
            Ok(Event::Incoming(Incoming::Publish(message))) => message,
            Ok(_) => continue,
            Err(error) => {
                pending.done = true;
                return Some((Err(error), pending));
            }
        };
        if message.payload.len() > pending.limit {
            continue;
        }
        let Ok(packet) = crate::IncomingResponseDeserializer::fromBytes(&message.payload) else {
            continue;
        };
        if packet.id != pending.id {
            continue;
        }
        pending.done = packet.isDisposed;
        if let Some(error) = packet.err.filter(|error| !error.is_null()) {
            pending.done = true;
            return Some((Err(RpcException::new(error)), pending));
        }
        if let Some(value) = packet.response {
            return Some((Ok(value), pending));
        }
        if pending.done {
            return None;
        }
    }
}
async fn deadline<T>(
    time: Instant,
    task: impl Future<Output = Result<T, RpcException>>,
) -> Result<T, RpcException> {
    timeout_at(time, task)
        .await
        .map_err(|_| RpcException::new("MQTT operation timed out"))?
}
fn disconnected() -> RpcException {
    RpcException::new("MQTT connection closed")
}
