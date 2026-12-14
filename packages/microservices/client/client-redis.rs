use super::{ClientProxy, ResponseStream, client_proxy::ClientFuture};
use crate::{
    PacketMetadata, ReadPacket, RedisOptions, RpcException,
    interfaces::redis_options::{self, replyChannel},
    transformPatternToRoute,
};
use futures_util::{Stream, StreamExt, stream};
use redis::{AsyncCommands, Client, Msg, aio::MultiplexedConnection};
use serde_json::Value;
use std::{pin::Pin, sync::Arc};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, timeout, timeout_at},
};
use uuid::Uuid;

struct Connection {
    publisher: MultiplexedConnection,
    shutdown: watch::Sender<bool>,
}
struct Pending {
    events: crate::events::DriverEvents,
    messages: Pin<Box<dyn Stream<Item = Msg> + Send>>,
    id: String,
    shutdown: watch::Receiver<bool>,
    deadline: Instant,
    limit: usize,
    done: bool,
    _permit: OwnedSemaphorePermit,
}

pub struct ClientRedis {
    events: crate::events::DriverEvents,
    client: Client,
    options: RedisOptions,
    connection: Mutex<Option<Connection>>,
    requests: Arc<Semaphore>,
}
impl ClientRedis {
    pub fn new(options: RedisOptions) -> Result<Self, RpcException> {
        options.validate().map_err(RpcException::new)?;
        let client = Client::open(options.url.as_str()).map_err(redisError)?;
        let requests = Arc::new(Semaphore::new(options.maxInFlight));
        Ok(Self {
            events: Default::default(),
            client,
            options,
            connection: Mutex::new(None),
            requests,
        })
    }
    async fn publisher(
        &self,
    ) -> Result<(MultiplexedConnection, watch::Receiver<bool>), RpcException> {
        let mut current = self.connection.lock().await;
        if let Some(connection) = current.as_ref() {
            return Ok((
                connection.publisher.clone(),
                connection.shutdown.subscribe(),
            ));
        }
        let publisher = redis_options::publisher(&self.client, self.events.clone())
            .await
            .map_err(redisError)?;
        let (shutdown, signal) = watch::channel(false);
        *current = Some(Connection {
            publisher: publisher.clone(),
            shutdown,
        });
        drop(current);
        self.events.transition("connected", "");
        self.events.emit("connect", "pub");
        self.events.emit("ready", "pub");
        Ok((publisher, signal))
    }

    async fn invalidate(
        &self,
        signal: &watch::Receiver<bool>,
        error: redis::RedisError,
    ) -> RpcException {
        let mut guard = self.connection.lock().await;
        if guard
            .as_ref()
            .is_some_and(|c| signal.same_channel(&c.shutdown.subscribe()))
        {
            if let Some(old) = guard.take() {
                old.shutdown.send_replace(true);
            }
            drop(guard);
            self.events.emitPayload("error", ("pub", error.to_string()));
            self.events.emitText("error", &error.to_string());
            self.events.disconnected();
            self.events.emit("close", "pub");
            self.events.transition("reconnecting", "");
            self.events.emit("reconnecting", "pub");
        }
        redisError(error)
    }
    fn encode(&self, packet: ReadPacket) -> Result<Vec<u8>, RpcException> {
        let body = serde_json::to_vec(&packet).map_err(|_| RpcException::internal())?;
        if body.len() > self.options.maxPayloadBytes {
            return Err(RpcException::new(
                "Redis packet exceeds the configured size limit",
            ));
        }
        Ok(body)
    }
}

impl ClientProxy for ClientRedis {
    fn events(&self) -> Option<&crate::events::DriverEvents> {
        Some(&self.events)
    }
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> = (Box::pin(async move {
                timeout(self.options.timeout, self.publisher())
                    .await
                    .map_err(|_| timeoutError())??;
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
                    self.events.emit("close", "pub");
                    self.events.emit("end", "pub");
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
            let deadline = Instant::now() + self.options.timeout;
            let id = Uuid::new_v4().to_string();
            let channel = transformPatternToRoute(&pattern);
            let payload = self.encode(ReadPacket {
                pattern,
                data,
                metadata,
                id: Some(id.clone()),
            })?;
            let request = async {
                let permit = self
                    .requests
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| disconnected())?;
                let (mut publisher, mut shutdown) = self.publisher().await?;
                let messages = tokio::select! {
                    biased;
                    _ = shutdown.changed() => return Err(disconnected()),
                    result = async {
                        let subscriber = redis_options::subscriber(
                            &self.client, self.events.clone(), vec![replyChannel(&channel)]).await?;
                        self.events.emit("connect","sub");
                        self.events.emit("ready","sub");
                        publisher.publish::<_, _, usize>(channel, payload).await?;
                        Ok::<_, redis::RedisError>(subscriber)
                    } =>match result{Ok(stream)=>stream,Err(err)=>return Err(self.invalidate(&shutdown,err).await)},
                };
                let pending = Pending {
                    events: self.events.clone(),
                    messages,
                    id,
                    shutdown,
                    deadline,
                    limit: self.options.maxPayloadBytes,
                    done: false,
                    _permit: permit,
                };
                Ok(Box::pin(stream::unfold(pending, nextResponse)) as ResponseStream)
            };
            timeout_at(deadline, request)
                .await
                .map_err(|_| timeoutError())?
        })
    }
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let channel = transformPatternToRoute(&pattern);
            let payload = self.encode(ReadPacket {
                pattern,
                data,
                metadata,
                id: None,
            })?;
            timeout(self.options.timeout, async {
                let (mut publisher, mut shutdown) = self.publisher().await?;
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => Err(disconnected()),
                    result = publisher.publish::<_, _, usize>(channel, payload) =>match result{Ok(_)=>Ok(()),Err(err)=>Err(self.invalidate(&shutdown,err).await)},
                }
            }).await.map_err(|_| timeoutError())?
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
            result = timeout_at(pending.deadline, pending.messages.next()) => match result {
                Ok(Some(message)) => Ok(message),
                Ok(None) => Err(disconnected()),
                Err(_) => Err(timeoutError()),
            },
        };
        let message = match message {
            Ok(message) => message,
            Err(error) => {
                pending.done = true;
                return Some((Err(error), pending));
            }
        };
        let payload = message.get_payload_bytes();
        if payload.len() > pending.limit {
            continue;
        }
        let Ok(packet) = crate::IncomingResponseDeserializer::fromBytes(payload) else {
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

fn disconnected() -> RpcException {
    RpcException::new("Redis connection closed")
}
fn timeoutError() -> RpcException {
    RpcException::new("Redis operation timed out")
}
fn redisError(error: redis::RedisError) -> RpcException {
    RpcException::new(error.to_string())
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.events.emit("close", "sub");
        self.events.emit("end", "sub");
    }
}
