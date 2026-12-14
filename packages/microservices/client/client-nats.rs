use super::{ClientProxy, ResponseStream, client_proxy::ClientFuture};
use crate::nats_driver::{Client, StatusCode, Subscriber};
use crate::{
    NatsOptions, PacketMetadata, ReadPacket, RpcException, interfaces::nats_options::headers,
    transformPatternToRoute,
};
use futures_util::{StreamExt, stream};
use serde_json::Value;
use std::sync::Arc;
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, timeout_at},
};
use uuid::Uuid;

struct Connection {
    client: Client,
    shutdown: watch::Sender<bool>,
}
struct Pending {
    subscription: Subscriber,
    id: String,
    shutdown: watch::Receiver<bool>,
    deadline: Instant,
    limit: usize,
    done: bool,
    _permit: OwnedSemaphorePermit,
}

pub struct ClientNats {
    events: crate::events::DriverEvents,
    options: NatsOptions,
    connection: Mutex<Option<Connection>>,
    requests: Arc<Semaphore>,
}
impl ClientNats {
    pub fn new(options: NatsOptions) -> Result<Self, RpcException> {
        options.validate().map_err(RpcException::new)?;
        let requests = Arc::new(Semaphore::new(options.maxInFlight));
        Ok(Self {
            events: Default::default(),
            options,
            connection: Mutex::new(None),
            requests,
        })
    }
    async fn client(&self) -> Result<(Client, watch::Receiver<bool>), RpcException> {
        let mut current = self.connection.lock().await;
        if let Some(connection) = current.as_ref() {
            return Ok((connection.client.clone(), connection.shutdown.subscribe()));
        }
        let client = self
            .options
            .connect(self.events.clone())
            .await
            .map_err(RpcException::new)?;
        let (shutdown, signal) = watch::channel(false);
        *current = Some(Connection {
            client: client.clone(),
            shutdown,
        });
        Ok((client, signal))
    }
    fn encode(&self, packet: ReadPacket) -> Result<Vec<u8>, RpcException> {
        let payload = crate::NatsRecordSerializer::serialize(&packet)
            .map_err(|_| RpcException::internal())?;
        if payload.len() > self.options.maxPayloadBytes {
            return Err(RpcException::new(
                "NATS packet exceeds the configured size limit",
            ));
        }
        Ok(payload)
    }
}
impl ClientProxy for ClientNats {
    fn events(&self) -> Option<&crate::events::DriverEvents> {
        Some(&self.events)
    }
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> = (Box::pin(async move {
                deadline(Instant::now() + self.options.timeout, self.client()).await?;
                Ok(())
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
                if let Some(connection) = self.connection.lock().await.take() {
                    connection.shutdown.send_replace(true);
                }
                Ok(())
            }))
            .await;
            match &result {
                Ok(()) => {
                    self.events.disconnected();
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
        Box::pin(async move {
            let expires = Instant::now() + self.options.timeout;
            let id = Uuid::new_v4().to_string();
            let subject = transformPatternToRoute(&pattern);
            let headers = headers(metadata)?;
            let data = self.encode(ReadPacket {
                pattern,
                data,
                id: Some(id.clone()),
                metadata: Default::default(),
            })?;
            deadline(expires, async {
                let permit = self.requests.clone().acquire_owned().await.map_err(|_| disconnected())?;
                let (client, mut shutdown) = self.client().await?;
                let subscription = tokio::select! {
                    biased;
                    _ = shutdown.changed() => return Err(disconnected()),
                    result = async {
                        let inbox = client.new_inbox();
                        let subscription = client.subscribe(inbox.clone()).await.map_err(natsError)?;
                        client.publish_with_reply_and_headers(subject, inbox, headers, data.into()).await.map_err(natsError)?;
                        Ok::<_, RpcException>(subscription)
                    } => result?,
                };
                let pending = Pending {
                    subscription, id, shutdown, deadline: expires, limit: self.options.maxPayloadBytes,
                    done: false, _permit: permit,
                };
                Ok(Box::pin(stream::unfold(pending, nextResponse)) as ResponseStream)
            }).await
        })
    }
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let subject = transformPatternToRoute(&pattern);
            let headers = headers(metadata)?;
            let data = self.encode(ReadPacket {
                pattern,
                data,
                id: None,
                metadata: Default::default(),
            })?;
            deadline(Instant::now() + self.options.timeout, async {
                let (client, mut shutdown) = self.client().await?;
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => Err(disconnected()),
                    result = client.publish_with_headers(subject, headers, data.into()) => result.map_err(natsError),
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
        let message = tokio::select! {
            biased;
            _ = pending.shutdown.changed() => Err(disconnected()),
            result = deadline(pending.deadline, async { pending.subscription.next().await.ok_or_else(disconnected) }) => result,
        };
        let message = match message {
            Ok(message) if message.status == Some(StatusCode::NO_RESPONDERS) => {
                pending.done = true;
                return Some((
                    Err(RpcException::new(
                        "There is no matching message handler defined in the remote service.",
                    )),
                    pending,
                ));
            }
            Ok(message) => message,
            Err(error) => {
                pending.done = true;
                return Some((Err(error), pending));
            }
        };
        if message.payload.len() > pending.limit {
            continue;
        }
        let packet = match crate::NatsResponseJSONDeserializer::deserialize(&message.payload) {
            Ok(packet) if packet.id != pending.id => continue,
            Ok(packet) => packet,
            Err(_) => {
                if let Ok(data) = serde_json::from_slice(&message.payload) {
                    pending.done = true;
                    return Some((Ok(data), pending));
                }
                continue;
            }
        };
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
        .map_err(|_| RpcException::new("NATS operation timed out"))?
}
fn disconnected() -> RpcException {
    RpcException::new("NATS connection closed")
}
fn natsError(error: impl std::fmt::Display) -> RpcException {
    RpcException::new(error.to_string())
}

impl ClientNats {
    pub fn requestRecord(
        &self,
        pattern: Value,
        record: crate::NatsRecord,
    ) -> ClientFuture<'_, ResponseStream> {
        self.request(pattern, record.data, record.headers)
    }
    pub fn emitRecord(&self, pattern: Value, record: crate::NatsRecord) -> ClientFuture<'_, ()> {
        self.emit(pattern, record.data, record.headers)
    }
}
