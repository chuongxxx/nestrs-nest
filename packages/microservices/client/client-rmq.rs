use super::{ClientProxy, ResponseStream, client_proxy::ClientFuture};
use crate::{
    PacketMetadata, ReadPacket, RmqOptions, RpcException,
    interfaces::rmq_options::{openChannel, rmqError},
};
use amqprs::{
    channel::{
        BasicConsumeArguments, BasicPublishArguments, Channel, ConsumerMessage,
        QueueDeclareArguments,
    },
    connection::Connection,
};
use futures_util::stream;
use serde_json::Value;
use std::sync::Arc;
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc::UnboundedReceiver, watch},
    time::{Instant, timeout_at},
};
use uuid::Uuid;

struct Session {
    connection: Connection,
    shutdown: watch::Sender<bool>,
}
struct RequestChannel(Option<Channel>);
impl RequestChannel {
    fn get(&self) -> &Channel {
        self.0
            .as_ref()
            .expect("AMQP request channel available until drop")
    }
}
impl Drop for RequestChannel {
    fn drop(&mut self) {
        if let Some(channel) = self.0.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                let _ = channel.close().await;
            });
        }
    }
}
struct Pending {
    _channel: RequestChannel,
    messages: UnboundedReceiver<ConsumerMessage>,
    shutdown: watch::Receiver<bool>,
    id: String,
    expiry: Instant,
    limit: usize,
    _permit: OwnedSemaphorePermit,
    done: bool,
}
pub struct ClientRMQ {
    events: crate::events::DriverEvents,
    options: RmqOptions,
    session: Mutex<Option<Session>>,
    requests: Arc<Semaphore>,
}
impl ClientRMQ {
    pub fn new(options: RmqOptions) -> Result<Self, RpcException> {
        options.validate()?;
        let requests = Arc::new(Semaphore::new(usize::from(options.prefetchCount)));
        Ok(Self {
            events: Default::default(),
            options,
            session: Mutex::new(None),
            requests,
        })
    }
    async fn connection(&self) -> Result<(Connection, watch::Receiver<bool>), RpcException> {
        let mut session = self.session.lock().await;
        if let Some(session) = session
            .as_ref()
            .filter(|session| session.connection.is_open())
        {
            return Ok((session.connection.clone(), session.shutdown.subscribe()));
        }
        let connection = self.options.connect(self.events.clone()).await?;
        let setup = RequestChannel(Some(openChannel(&connection).await?));
        self.options.declare(setup.get()).await?;
        let (shutdown, signal) = watch::channel(false);
        *session = Some(Session {
            connection: connection.clone(),
            shutdown,
        });
        drop(session);
        self.events.connected();
        Ok((connection, signal))
    }
    fn encode(&self, packet: ReadPacket) -> Result<Vec<u8>, RpcException> {
        let body =
            crate::RmqRecordSerializer::serialize(&packet).map_err(|_| RpcException::internal())?;
        if body.len() > self.options.maxPayloadBytes {
            return Err(RpcException::new(
                "RabbitMQ packet exceeds the configured size limit",
            ));
        }
        Ok(body)
    }
}
impl ClientProxy for ClientRMQ {
    fn events(&self) -> Option<&crate::events::DriverEvents> {
        Some(&self.events)
    }
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> = (Box::pin(async move {
                deadline(Instant::now() + self.options.timeout, self.connection()).await?;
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
                let mut session = self.session.lock().await;
                if let Some(current) = session.take() {
                    current.shutdown.send_replace(true);
                    deadline(Instant::now() + self.options.timeout, async {
                        match current.connection.close().await {
                            Ok(()) => Ok(()),
                            // Connection shutdown can drop the AMQP close responder itself.
                            Err(amqprs::error::Error::InternalChannelError(reason))
                                if reason == "channel closed" =>
                            {
                                Ok(())
                            }
                            Err(error) => Err(rmqError(error)),
                        }
                    })
                    .await?;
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
        self.requestRecord(
            pattern,
            crate::RmqRecord {
                data,
                options: crate::RmqRecordOptions {
                    headers: metadata,
                    ..Default::default()
                },
            },
        )
    }
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()> {
        self.emitRecord(
            pattern,
            crate::RmqRecord {
                data,
                options: crate::RmqRecordOptions {
                    headers: metadata,
                    ..Default::default()
                },
            },
        )
    }
}
impl ClientRMQ {
    pub fn requestRecord(
        &self,
        pattern: Value,
        record: crate::RmqRecord,
    ) -> ClientFuture<'_, ResponseStream> {
        Box::pin(async move {
            let crate::RmqRecord { data, options } = record;
            let expiry = Instant::now() + self.options.timeout;
            let id = Uuid::new_v4().to_string();
            let payload = self.encode(ReadPacket {
                pattern,
                data,
                id: Some(id.clone()),
                metadata: Default::default(),
            })?;
            let mut properties = options.properties(self.options.persistent)?;
            let mut args = BasicPublishArguments::new("", &self.options.queue);
            args.mandatory = options.mandatory;
            deadline(expiry, async {
                let permit = self.requests.clone().acquire_owned().await.map_err(|_| disconnected())?;
                let (connection, mut shutdown) = self.connection().await?;
                let (channel, messages) = tokio::select! {
                    biased;
                    _ = shutdown.changed() => return Err(disconnected()),
                    result = async {
                        let channel = RequestChannel(Some(openChannel(&connection).await?));
                        let (reply, _, _) = channel.get().queue_declare(QueueDeclareArguments::new("").exclusive(true).auto_delete(true).finish())
                            .await.map_err(rmqError)?.ok_or_else(RpcException::internal)?;
                        let (_, messages) = channel.get().basic_consume_rx(BasicConsumeArguments::new(&reply, "").manual_ack(false).finish())
                            .await.map_err(rmqError)?;
                        properties.with_correlation_id(&id).with_reply_to(&reply);
                        channel.get().basic_publish(properties, payload, args).await.map_err(rmqError)?;
                        Ok::<_, RpcException>((channel, messages))
                    } => result?,
                };
                Ok(Box::pin(stream::unfold(Pending {
                    _channel: channel, messages, shutdown, id, expiry, limit: self.options.maxPayloadBytes,
                    done: false, _permit: permit,
                }, nextResponse)) as ResponseStream)
            }).await
        })
    }
    pub fn emitRecord(&self, pattern: Value, record: crate::RmqRecord) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let crate::RmqRecord { data, options } = record;
            let payload = self.encode(ReadPacket {
                pattern,
                data,
                id: None,
                metadata: Default::default(),
            })?;
            let properties = options.properties(self.options.persistent)?;
            let mut args = BasicPublishArguments::new("", &self.options.queue);
            args.mandatory = options.mandatory;
            deadline(Instant::now() + self.options.timeout, async {
                let (connection, mut shutdown) = self.connection().await?;
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => Err(disconnected()),
                    result = async {
                        let channel = RequestChannel(Some(openChannel(&connection).await?));

                        channel.get().basic_publish(properties, payload, args).await.map_err(rmqError)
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
        let message = tokio::select! {
            biased;
            _ = pending.shutdown.changed() => Err(disconnected()),
            result = deadline(pending.expiry, async { pending.messages.recv().await.ok_or_else(disconnected) }) => result,
        };
        let message = match message {
            Ok(message) => message,
            Err(error) => {
                pending.done = true;
                return Some((Err(error), pending));
            }
        };
        let (Some(properties), Some(body)) = (message.basic_properties, message.content) else {
            continue;
        };
        if properties.correlation_id() != Some(&pending.id) || body.len() > pending.limit {
            continue;
        }
        let Ok(packet) = crate::IncomingResponseDeserializer::fromBytes(&body) else {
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
        .map_err(|_| RpcException::new("RabbitMQ operation timed out"))?
}
fn disconnected() -> RpcException {
    RpcException::new("RabbitMQ connection closed")
}
