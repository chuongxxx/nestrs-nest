use super::Server;
use crate::{
    ReadPacket, RmqOptions, RpcContext, Transport,
    interfaces::rmq_options::{metadata, openChannel, rmqError},
    transformPatternToRoute,
};
use amqprs::{
    BasicProperties,
    channel::{
        BasicAckArguments, BasicConsumeArguments, BasicPublishArguments, BasicQosArguments,
        BasicRejectArguments, Channel, ConsumerMessage,
    },
};
use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
use std::sync::Arc;
use tokio::{
    sync::{Mutex, mpsc::UnboundedReceiver, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

struct Runtime {
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}
#[derive(Clone)]
pub struct ServerRMQ {
    pub events: crate::events::DriverEvents,
    server: Arc<Server>,
    options: RmqOptions,
    runtime: Arc<Mutex<Option<Runtime>>>,
}
impl ServerRMQ {
    pub fn new(server: Arc<Server>, options: RmqOptions) -> Self {
        Self {
            events: Default::default(),
            server,
            options,
            runtime: Arc::default(),
        }
    }
    pub fn on(&self, event: &str, callback: nest_common::interfaces::TransportEventCallback) {
        self.events.on(event, callback)
    }
    pub async fn listen(&self) -> Result<(), String> {
        let result = self.listen_inner().await;
        match &result {
            Ok(_address) => {
                self.events.connected();
            }
            Err(err) => self.events.failure(err),
        }
        result
    }
    async fn listen_inner(&self) -> Result<(), String> {
        self.options.validate().map_err(|error| error.to_string())?;
        let mut runtime = self.runtime.lock().await;
        if runtime
            .as_ref()
            .is_some_and(|runtime| !runtime.task.is_finished())
        {
            return Ok(());
        }
        let (connection, consumer, publisher, messages) = timeout(self.options.timeout, async {
            let connection = self.options.connect(self.events.clone()).await?;
            let consumer = openChannel(&connection).await?;
            self.options.declare(&consumer).await?;
            consumer
                .basic_qos(BasicQosArguments::new(0, self.options.prefetchCount, false))
                .await
                .map_err(rmqError)?;
            let (_, messages) = consumer
                .basic_consume_rx(
                    BasicConsumeArguments::new(&self.options.queue, "")
                        .manual_ack(true)
                        .finish(),
                )
                .await
                .map_err(rmqError)?;
            let publisher = openChannel(&connection).await?;
            Ok::<_, crate::RpcException>((connection, consumer, publisher, messages))
        })
        .await
        .map_err(|_| "RabbitMQ transport startup timed out".to_owned())?
        .map_err(|error| error.to_string())?;
        let (shutdown, signal) = watch::channel(false);
        let server = self.server.clone();
        let options = self.options.clone();
        let task = tokio::spawn(async move {
            run(server, options, consumer, publisher, messages, signal).await;
            let _ = connection.close().await;
        });
        *runtime = Some(Runtime { shutdown, task });
        Ok(())
    }
    pub async fn close(&self) -> Result<(), String> {
        let result = self.close_inner().await;
        if let Err(error) = &result {
            self.events.failure(error)
        } else if self.events.status() != Some("disconnected") {
            self.events.disconnected();
            self.events.emit("close", "close");
        }
        result
    }
    async fn close_inner(&self) -> Result<(), String> {
        let mut runtime = self.runtime.lock().await;
        let Some(active) = runtime.as_mut() else {
            return Ok(());
        };
        active.shutdown.send_replace(true);
        if timeout(self.options.timeout, &mut active.task)
            .await
            .is_err()
        {
            active.task.abort();
            let _ = (&mut active.task).await;
        }
        runtime.take();
        Ok(())
    }
}
impl NativeTransport for ServerRMQ {
    fn onTransportPayload(
        &self,
        key: nest_common::interfaces::TransportEventKey,
        callback: nest_common::interfaces::TransportPayloadCallback,
    ) -> bool {
        self.events.onPayload(key, callback);
        true
    }
    fn onTransportEvent(
        &self,
        event: &str,
        callback: nest_common::interfaces::TransportEventCallback,
    ) -> bool {
        if matches!(
            event,
            "registered" | "starting" | "running" | "stopping" | "failed"
        ) {
            return false;
        }
        self.events.on(event, callback);
        true
    }
    fn start(&self, app: NestApplicationContext) -> StreamFuture {
        let mut server = self.clone();
        Box::pin(async move {
            server.server = crate::MicroservicesModule::setupListeners(
                &app,
                &server.server,
                crate::Transport::RMQ,
            )?;
            server.listen().await
        })
    }
    fn stop(&self) -> StreamFuture {
        let server = self.clone();
        Box::pin(async move { server.close().await })
    }
}

async fn run(
    server: Arc<Server>,
    options: RmqOptions,
    consumer: Channel,
    publisher: Channel,
    mut messages: UnboundedReceiver<ConsumerMessage>,
    mut shutdown: watch::Receiver<bool>,
) {
    let publisher = Arc::new(Mutex::new(publisher));
    let mut workers = JoinSet::new();
    while !*shutdown.borrow() {
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = workers.join_next(), if !workers.is_empty() => {},
            message = messages.recv(), if workers.len() < usize::from(options.prefetchCount) => {
                let Some(message) = message else { break };
                let (server, consumer, publisher) = (server.clone(), consumer.clone(), publisher.clone());
                let limit = options.maxPayloadBytes;
                workers.spawn(async move { handleMessage(server, consumer, publisher, message, limit).await; });
            }
        }
    }
    workers.shutdown().await;
}

async fn handleMessage(
    server: Arc<Server>,
    consumer: Channel,
    publisher: Arc<Mutex<Channel>>,
    message: ConsumerMessage,
    maxPayloadBytes: usize,
) {
    let (Some(delivery), Some(properties), Some(body)) = (
        message.deliver.as_ref(),
        message.basic_properties.as_ref(),
        message.content.as_ref(),
    ) else {
        return;
    };
    let tag = delivery.delivery_tag();
    let redelivered = delivery.redelivered();
    let packet = (body.len() <= maxPayloadBytes)
        .then(|| serde_json::from_slice::<ReadPacket>(body).ok())
        .flatten();
    let Some(mut packet) = packet else {
        let _ = consumer
            .basic_reject(BasicRejectArguments::new(tag, false))
            .await;
        return;
    };
    packet.metadata.extend(metadata(properties));
    let replyTo = properties.reply_to().cloned();
    let correlation = properties
        .correlation_id()
        .cloned()
        .or_else(|| packet.id.clone());
    let context = RpcContext {
        args: crate::BaseRpcContext::new(vec![
            Arc::new(message),
            Arc::new(consumer.clone()),
            Arc::new(transformPatternToRoute(&packet.pattern)),
        ]),
        transport: Transport::RMQ,
        pattern: transformPatternToRoute(&packet.pattern),
        metadata: packet.metadata.clone(),
        peer: None,
    };
    let delivered = server
        .dispatch(packet, context, |packet| {
            let (publisher, replyTo, correlation) =
                (publisher.clone(), replyTo.clone(), correlation.clone());
            async move {
                let (Some(replyTo), Some(correlation)) = (replyTo, correlation) else {
                    return false;
                };
                let Ok(body) = serde_json::to_vec(&packet) else {
                    return false;
                };
                if body.len() > maxPayloadBytes {
                    return false;
                }
                let properties = BasicProperties::default()
                    .with_content_type("application/json")
                    .with_correlation_id(&correlation)
                    .finish();
                publisher
                    .lock()
                    .await
                    .basic_publish(properties, body, BasicPublishArguments::new("", &replyTo))
                    .await
                    .is_ok()
            }
        })
        .await;
    if delivered {
        let _ = consumer.basic_ack(BasicAckArguments::new(tag, false)).await;
    } else {
        // Preserve a first transient failure while preventing endlessly retried poison deliveries.
        let _ = consumer
            .basic_reject(BasicRejectArguments::new(tag, !redelivered))
            .await;
    }
}
