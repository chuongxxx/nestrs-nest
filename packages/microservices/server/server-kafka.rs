use super::Server;
use crate::{
    KafkaOptions, RpcContext, RpcException, Transport,
    interfaces::kafka_options::{
        CORRELATION_ID, NEST_ERR, NEST_IS_DISPOSED, NEST_NO_RESPONSE, REPLY_PARTITION, REPLY_TOPIC,
        asKafkaPayload, headerValue, validateTopic,
    },
};
use futures_util::FutureExt;
use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
use rdkafka::{
    Message, Offset, TopicPartitionList,
    consumer::{CommitMode, Consumer},
    message::{Header, OwnedHeaders, OwnedMessage},
    producer::FutureRecord,
};
use std::{collections::BTreeMap, sync::Arc};
use tokio::{
    sync::{Mutex, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

struct Runtime {
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<(), String>>,
}
#[derive(Clone)]
pub struct ServerKafka {
    pub events: crate::events::DriverEvents,
    server: Arc<Server>,
    options: KafkaOptions,
    runtime: Arc<Mutex<Option<Runtime>>>,
}
impl ServerKafka {
    pub fn new(server: Arc<Server>, options: KafkaOptions) -> Self {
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
        let group = format!("{}-server", self.options.groupId);
        let config = self.options.config(&group);
        let context = crate::KafkaClientContext::fromOptions(&self.options)
            .await
            .map_err(|error| error.to_string())?;
        let consumer: crate::KafkaConsumer = config
            .create_with_context(context.clone())
            .map_err(|error| error.to_string())?;
        let producer: crate::KafkaProducer = config
            .create_with_context(context)
            .map_err(|error| error.to_string())?;
        let patterns = self.server.patterns();
        for topic in &patterns {
            validateTopic(topic).map_err(|error| error.to_string())?;
        }
        if !patterns.is_empty() {
            consumer
                .subscribe(&patterns.iter().map(String::as_str).collect::<Vec<_>>())
                .map_err(|error| error.to_string())?;
        }
        let (stop, signal) = watch::channel(false);

        let events = self.events.clone();
        let server = self.server.clone();
        let options = self.options.clone();
        let task = tokio::spawn(async move {
            let result = run(events.clone(), server, options, consumer, producer, signal).await;
            events.transition("stopped", "stop");
            if result.is_err() {
                events.transition("crashed", "crash");
            }
            result
        });
        *runtime = Some(Runtime { stop, task });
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
        active.stop.send_replace(true);
        let result = match timeout(self.options.timeout, &mut active.task).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => {
                active.task.abort();
                let _ = (&mut active.task).await;
                Err("Kafka shutdown timed out".into())
            }
        };
        runtime.take();
        result
    }
}
impl NativeTransport for ServerKafka {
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
                crate::Transport::KAFKA,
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
    events: crate::events::DriverEvents,
    server: Arc<Server>,
    options: KafkaOptions,
    consumer: crate::KafkaConsumer,
    producer: crate::KafkaProducer,
    mut stop: watch::Receiver<bool>,
) -> Result<(), String> {
    let consumer = Arc::new(consumer);
    while !*stop.borrow() {
        let first = tokio::select! {
                   biased;
                   _ = stop.changed() => break,

        result=consumer.recv()=>match result {
        Ok(message)=>{events.connected();message.detach()}
        Err(error)=>{
        use rdkafka::error::RDKafkaErrorCode::*;
        events.emit("error",&error.to_string());
        // Metadata propagation and leader election can briefly leave a
        // subscribed partition without a leader. Keep the group alive.
        if !matches!(error.rdkafka_error_code(),Some(
        BrokerTransportFailure|UnknownPartition|UnknownTopic|AllBrokersDown|OperationTimedOut|
        WaitingForCoordinator|Retry|UnknownTopicOrPartition|LeaderNotAvailable|NotLeaderForPartition|
        RequestTimedOut|ReplicaNotAvailable|CoordinatorLoadInProgress|CoordinatorNotAvailable|NotCoordinator|
        RebalanceInProgress|OffsetNotAvailable|UnknownTopicId)) && !(options.oauthBearerProvider.is_some() && error.rdkafka_error_code()==Some(Authentication)) {
                events.disconnected();return Err(error.to_string());
        }
        events.transition("rebalancing","rebalancing");
        tokio::select!{_=stop.changed()=>break,_=tokio::time::sleep(std::time::Duration::from_millis(100))=>continue}
        }
        },
               };
        let mut partitioned = BTreeMap::<(String, i32), Vec<OwnedMessage>>::new();
        let key = (first.topic().to_owned(), first.partition());
        partitioned.entry(key).or_default().push(first);
        for _ in 1..options.maxBatchSize {
            let Some(Ok(message)) = consumer.recv().now_or_never() else {
                break;
            };
            let key = (message.topic().to_owned(), message.partition());
            partitioned.entry(key).or_default().push(message.detach());
        }
        let mut workers = JoinSet::new();
        for ((topic, partition), messages) in partitioned {
            let (server, producer, options) = (server.clone(), producer.clone(), options.clone());
            let consumer = consumer.clone();
            workers.spawn(async move {
                let mut nextOffset = None;
                for message in messages {
                    if !handleMessage(&server, &producer, &options, &message, &consumer).await {
                        return (topic, partition, nextOffset, Some(message.offset()));
                    }
                    nextOffset = Some(message.offset() + 1);
                }
                (topic, partition, nextOffset, None)
            });
        }
        let mut offsets = TopicPartitionList::new();
        let mut retry = Vec::new();
        while let Some(result) = workers.join_next().await {
            let (topic, partition, next, complete) = result.map_err(|error| error.to_string())?;
            if let Some(offset) = complete {
                retry.push((topic.clone(), partition, offset))
            }
            if let Some(next) = next {
                offsets
                    .add_partition_offset(&topic, partition, Offset::Offset(next))
                    .map_err(|error| error.to_string())?;
            }
        }
        if offsets.count() > 0 {
            consumer
                .commit(&offsets, CommitMode::Async)
                .map_err(|error| error.to_string())?;
        }
        if !retry.is_empty() {
            // A partition stops at its first failed delivery. Never commit or skip the rest of that batch.
            let handle = consumer.clone();
            let limit = options.timeout;
            tokio::task::spawn_blocking(move || {
                for (topic, partition, offset) in retry {
                    handle
                        .seek(&topic, partition, Offset::Offset(offset), limit)
                        .map_err(|e| e.to_string())?;
                }
                Ok::<_, String>(())
            })
            .await
            .map_err(|e| e.to_string())??;
            tokio::select! {_=stop.changed()=>break,_=tokio::time::sleep(std::time::Duration::from_millis(100))=>{}}
        }
    }
    Ok(())
}

async fn handleMessage(
    server: &Server,
    producer: &crate::KafkaProducer,
    options: &KafkaOptions,
    message: &OwnedMessage,
    consumer: &Arc<crate::KafkaConsumer>,
) -> bool {
    if crate::KafkaParser::getMessageSize(message) > options.maxPayloadBytes {
        return true;
    }
    let replyTo = headerValue(message, REPLY_TOPIC).filter(|topic| validateTopic(topic).is_ok());
    let partition = headerValue(message, REPLY_PARTITION)
        .and_then(|partition| partition.parse::<i32>().ok())
        .filter(|partition| *partition >= 0);
    let packet = crate::KafkaRequestDeserializer::deserialize(message);
    let metadata = packet.metadata.clone();
    let context = RpcContext {
        args: crate::BaseRpcContext::new(vec![
            Arc::new(message.clone()),
            Arc::new(message.partition()),
            Arc::new(message.topic().to_owned()),
            Arc::new(consumer.clone()),
            Arc::new(crate::ctx_host::kafka_context::heartbeat(
                consumer.clone(),
                message.topic().into(),
                message.partition(),
            )),
            Arc::new(producer.clone()),
            Arc::new(metadata.clone()),
        ]),
        transport: Transport::KAFKA,
        pattern: message.topic().into(),
        metadata,
        peer: None,
    };
    server
        .dispatch(packet, context, |response| async move {
            let Some(topic) = replyTo else { return false };
            let mut headers = OwnedHeaders::new().insert(Header {
                key: CORRELATION_ID,
                value: Some(response.id.as_str()),
            });
            if response.isDisposed && response.response.is_none() && response.err.is_none() {
                headers = headers.insert(Header {
                    key: NEST_NO_RESPONSE,
                    value: Some("1"),
                });
            }
            let mut body = response.response.and_then(asKafkaPayload);
            let mut complete = response.isDisposed;
            let error = if body
                .as_ref()
                .is_some_and(|body| body.len() > options.maxPayloadBytes)
            {
                body = None;
                complete = true;
                Some(
                    RpcException::new("Kafka response exceeds the configured size limit")
                        .intoError(),
                )
            } else {
                response.err
            };
            let error = error.map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string())
            });
            if let Some(error) = error.as_deref() {
                headers = headers.insert(Header {
                    key: NEST_ERR,
                    value: Some(error),
                });
            }
            if complete {
                headers = headers.insert(Header {
                    key: NEST_IS_DISPOSED,
                    value: Some("true"),
                });
            }
            let mut record = FutureRecord::<str, [u8]>::to(topic).headers(headers);
            if let Some(partition) = partition {
                record = record.partition(partition);
            }
            if let Some(payload) = body.as_deref() {
                record = record.payload(payload);
            }
            producer.send(record, options.timeout).await.is_ok()
        })
        .await
}
