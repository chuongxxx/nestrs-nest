use super::Server;
use crate::{
    KafkaOptions, ReadPacket, RpcContext, RpcException, Transport,
    interfaces::kafka_options::{
        CORRELATION_ID, NEST_ERR, NEST_IS_DISPOSED, REPLY_PARTITION, REPLY_TOPIC, asKafkaPayload,
        fromKafkaPayload, headerValue, messageMetadata, validateTopic,
    },
};
use futures_util::FutureExt;
use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
use rdkafka::{
    Message, Offset, TopicPartitionList,
    consumer::{CommitMode, Consumer, StreamConsumer},
    message::{Header, OwnedHeaders, OwnedMessage},
    producer::{FutureProducer, FutureRecord},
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
    server: Arc<Server>,
    options: KafkaOptions,
    runtime: Arc<Mutex<Option<Runtime>>>,
}
impl ServerKafka {
    pub fn new(server: Arc<Server>, options: KafkaOptions) -> Self {
        Self {
            server,
            options,
            runtime: Arc::default(),
        }
    }
    pub async fn listen(&self) -> Result<(), String> {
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
        let consumer: StreamConsumer = config.create().map_err(|error| error.to_string())?;
        let producer: FutureProducer = config.create().map_err(|error| error.to_string())?;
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
        let task = tokio::spawn(run(
            self.server.clone(),
            self.options.clone(),
            consumer,
            producer,
            signal,
        ));
        *runtime = Some(Runtime { stop, task });
        Ok(())
    }
    pub async fn close(&self) -> Result<(), String> {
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
    fn start(&self, _: NestApplicationContext) -> StreamFuture {
        let server = self.clone();
        Box::pin(async move { server.listen().await })
    }
    fn stop(&self) -> StreamFuture {
        let server = self.clone();
        Box::pin(async move { server.close().await })
    }
}

async fn run(
    server: Arc<Server>,
    options: KafkaOptions,
    consumer: StreamConsumer,
    producer: FutureProducer,
    mut stop: watch::Receiver<bool>,
) -> Result<(), String> {
    while !*stop.borrow() {
        let first = tokio::select! {
            biased;
            _ = stop.changed() => break,
            result = consumer.recv() => result.map_err(|error| error.to_string())?.detach(),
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
            workers.spawn(async move {
                let mut nextOffset = None;
                for message in messages {
                    if !handleMessage(&server, &producer, &options, &message).await {
                        return (topic, partition, nextOffset, false);
                    }
                    nextOffset = Some(message.offset() + 1);
                }
                (topic, partition, nextOffset, true)
            });
        }
        let mut offsets = TopicPartitionList::new();
        let mut success = true;
        while let Some(result) = workers.join_next().await {
            let (topic, partition, next, complete) = result.map_err(|error| error.to_string())?;
            success &= complete;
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
        if !success {
            return Err("Kafka delivery failed before committing its offset".into());
        }
    }
    Ok(())
}

async fn handleMessage(
    server: &Server,
    producer: &FutureProducer,
    options: &KafkaOptions,
    message: &OwnedMessage,
) -> bool {
    if crate::KafkaParser::getMessageSize(message) > options.maxPayloadBytes {
        return true;
    }
    let replyTo = headerValue(message, REPLY_TOPIC).filter(|topic| validateTopic(topic).is_ok());
    let partition = headerValue(message, REPLY_PARTITION)
        .and_then(|partition| partition.parse::<i32>().ok())
        .filter(|partition| *partition >= 0);
    let id = replyTo.and_then(|_| headerValue(message, CORRELATION_ID));
    let metadata = messageMetadata(message);
    let packet = ReadPacket {
        pattern: message.topic().into(),
        data: fromKafkaPayload(message.payload()),
        id: id.map(str::to_owned),
        metadata: metadata.clone(),
    };
    let context = RpcContext {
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
