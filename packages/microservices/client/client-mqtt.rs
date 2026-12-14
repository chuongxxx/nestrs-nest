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
    events: crate::events::DriverEvents,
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
    events: crate::events::DriverEvents,
    options: MqttOptions,
    shutdown: Mutex<watch::Sender<bool>>,
    requests: Arc<Semaphore>,
}
impl ClientMqtt {
    pub fn new(options: MqttOptions) -> Result<Self, RpcException> {
        options.validate()?;
        let requests = Arc::new(Semaphore::new(options.maxInFlight));
        Ok(Self {
            events: Default::default(),
            options,
            shutdown: Mutex::new(watch::channel(false).0),
            requests,
        })
    }
    fn encode(&self, packet: ReadPacket) -> Result<Vec<u8>, RpcException> {
        let bytes = crate::MqttRecordSerializer::serialize(&packet)
            .map_err(|_| RpcException::internal())?;
        if bytes.len() > self.options.maxPayloadBytes {
            return Err(RpcException::new(
                "MQTT packet exceeds the configured size limit",
            ));
        }
        Ok(bytes)
    }
}
impl ClientProxy for ClientMqtt {
    fn events(&self) -> Option<&crate::events::DriverEvents> {
        Some(&self.events)
    }
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> = (Box::pin(async move {
                let (_client, mut driver) = self.options.session();
                let mut stopped = self.shutdown.lock().unwrap().subscribe();
                deadline(Instant::now() + self.options.timeout, async {
                    tokio::select! {
                        biased;
                        _ = stopped.changed() => Err(disconnected()),
                        result = ready(&mut driver,&self.events) => result,
                    }
                })
                .await
            }))
            .await;
            match &result {
                Ok(()) => {
                    self.events.connected();
                }
                Err(err) => self.events.failure(err),
            }
            result
        })
    }
    fn close(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> = (Box::pin(async move {
                let mut shutdown = self.shutdown.lock().unwrap();
                shutdown.send_replace(true);
                *shutdown = watch::channel(false).0;
                Ok(())
            }))
            .await;
            match &result {
                Ok(()) => {
                    self.events.transition("closed", "");
                    self.events.emit("end", "end");
                    self.events.emit("close", "close");
                }
                Err(err) => self.events.failure(err),
            }
            result
        })
    }
    fn request(
        &self,
        pattern: Value,
        data: Value,
        metadata: PacketMetadata,
    ) -> ClientFuture<'_, ResponseStream> {
        self.requestRecord(
            pattern,
            crate::MqttRecord {
                data,
                options: crate::MqttRecordOptions {
                    properties: publishProperties(metadata),
                    ..Default::default()
                },
            },
        )
    }
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()> {
        self.emitRecord(
            pattern,
            crate::MqttRecord {
                data,
                options: crate::MqttRecordOptions {
                    properties: publishProperties(metadata),
                    ..Default::default()
                },
            },
        )
    }
}
impl ClientMqtt {
    pub fn requestRecord(
        &self,
        pattern: Value,
        record: crate::MqttRecord,
    ) -> ClientFuture<'_, ResponseStream> {
        Box::pin(async move {
            let crate::MqttRecord { data, options } = record;
            let qos = options.qos.unwrap_or(self.options.qos);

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
                        ready(&mut driver,&self.events).await?;
                        subscribe(&client, &mut driver, vec![replyTopic(&topic)], self.options.qos).await?;
                        enqueue(&mut driver,topic,qos,payload,options)?;self.events.connected();if let Some(rumqttc::v5::Request::Publish(packet))=driver.pending.back(){self.events.emitPayload("packetsend",packet.clone());}self.events.emitText("packetsend","publish");
                        Ok::<_, RpcException>(permit)
                    } => result?,
                };
                Ok(Box::pin(stream::unfold(Pending {
                    events:self.events.clone(),driver, _client: client, shutdown, deadline: expires, id, limit: self.options.maxPayloadBytes, done: false, _permit: permit,
                }, nextResponse)) as ResponseStream)
            }).await
        })
    }
    pub fn emitRecord(&self, pattern: Value, record: crate::MqttRecord) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let crate::MqttRecord { data, options } = record;
            let qos = options.qos.unwrap_or(self.options.qos);

            let topic = transformPatternToRoute(&pattern);
            let payload = self.encode(ReadPacket {
                pattern,
                data,
                id: None,
                metadata: Default::default(),
            })?;
            let (_client, mut driver) = self.options.session();
            let mut shutdown = self.shutdown.lock().unwrap().subscribe();
            deadline(Instant::now() + self.options.timeout, async {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => Err(disconnected()),
                    result = async {
                        let _permit = self.requests.clone().acquire_owned().await.map_err(|_| disconnected())?;
                        ready(&mut driver,&self.events).await?;

 let mut attempt=options;let mut retry_id=None;
 loop {
 enqueue(&mut driver,topic.clone(),qos,payload.clone(),attempt.clone())?;
 if let (Some(id),Some(rumqttc::v5::Request::Publish(p)))=(retry_id,driver.pending.back_mut()){p.pkid=id;}
 self.events.connected();
 if let Some(rumqttc::v5::Request::Publish(packet))=driver.pending.back(){
 self.events.emitPayload("packetsend",packet.clone());
 }
 self.events.emitText("packetsend","publish");
 loop {
 let event=match driver.poll().await{
 Ok(event)=>event,
 Err(err) if qos==QoS::AtLeastOnce=>{
 self.events.failure(err);self.events.emit("offline","offline");self.events.transition("reconnecting","reconnect");
 tokio::time::sleep(std::time::Duration::from_millis(75)).await;
 // The event loop normally drops pending publishes on a fresh session.
 // This loop owns one publication. Resend it once per reconnection, retaining
 // its packet identifier, properties and DUP within the original deadline.
 let pending=driver.pending.iter().find_map(|req|if let rumqttc::v5::Request::Publish(p)=req{Some(p.pkid)}else{None});
 driver.pending.clear();
 ready(&mut driver,&self.events).await?;
 attempt.dup=true;
 retry_id=pending;
 break;
 }
 Err(err)=>return Err(mqttError(err)),
 };
 match event {
                                Event::Outgoing(rumqttc::Outgoing::Publish(_)) if qos == QoS::AtMostOnce => return Ok(()),
                                Event::Incoming(Incoming::PubAck(ack)) => {
                                    return match ack.reason {
                                        PubAckReason::Success | PubAckReason::NoMatchingSubscribers => Ok(()),
                                        _ => Err(RpcException::new("MQTT broker rejected publication")),
                                    };
                                }
                                Event::Incoming(Incoming::PubComp(_)) => return Ok(()),
                                _ => {}
                            }}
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
        if let Ok(Event::Incoming(packet)) = &event {
            pending.events.emitPayload("packetreceive", packet.clone());
            pending.events.emitText("packetreceive", "incoming");
        }

        let message = match event {
            Ok(Event::Incoming(Incoming::Publish(message))) => message,
            Ok(Event::Incoming(Incoming::Disconnect(reason))) => {
                pending.events.transition("disconnected", "");
                pending.events.emitPayload("disconnect", reason);
                pending.events.emitText("disconnect", "disconnected");
                pending.done = true;
                return Some((Err(disconnected()), pending));
            }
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

/// AsyncClient::publish_with_properties builds a fresh packet with DUP cleared.
/// Queue the typed packet on the request-owned event loop, preserving all flags.
fn enqueue(
    driver: &mut EventLoop,
    topic: String,
    qos: QoS,
    payload: Vec<u8>,
    options: crate::MqttRecordOptions,
) -> Result<(), RpcException> {
    use rumqttc::v5::{
        Request,
        mqttbytes::{v5::Publish, valid_topic},
    };
    if topic.is_empty()
        || topic.len() > crate::constants::MQTT_MAX_TOPIC_LENGTH
        || topic.contains('\0')
        || !valid_topic(&topic)
    {
        return Err(RpcException::new("Invalid MQTT publish topic"));
    }
    if options.dup && qos == QoS::AtMostOnce {
        return Err(RpcException::new("MQTT QoS 0 requires DUP=0"));
    }
    let mut packet = Publish::new(topic, qos, payload, Some(options.properties));
    packet.retain = options.retain;
    packet.dup = options.dup;
    driver.pending.push_back(Request::Publish(packet));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn dup_retain_and_qos_reach_the_wire_packet() {
        let (_client, mut driver) = MqttOptions::default().session();
        let options = crate::MqttRecordOptions {
            dup: true,
            retain: true,
            ..Default::default()
        };
        assert!(
            enqueue(
                &mut driver,
                "a".into(),
                QoS::AtMostOnce,
                vec![1],
                options.clone()
            )
            .is_err()
        );
        enqueue(&mut driver, "a".into(), QoS::AtLeastOnce, vec![1], options).unwrap();
        let Some(rumqttc::v5::Request::Publish(mut packet)) = driver.pending.pop_front() else {
            panic!()
        };
        packet.pkid = 1;
        let mut encoded = Default::default();
        packet.write(&mut encoded).unwrap();
        assert_eq!(encoded[0], 0x3b);
        assert!(packet.dup && packet.retain);
        assert_eq!(packet.qos, QoS::AtLeastOnce);
    }
}
