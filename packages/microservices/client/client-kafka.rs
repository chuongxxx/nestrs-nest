use super::{ClientProxy, ResponseStream, client_proxy::ClientFuture};
use crate::{
    KafkaOptions, PacketMetadata, RpcException,
    interfaces::kafka_options::{
        CORRELATION_ID, NEST_ERR, NEST_IS_DISPOSED, REPLY_PARTITION, REPLY_TOPIC, fromKafkaPayload,
        headerValue, kafkaError, validateTopic,
    },
    transformPatternToRoute,
};
use futures_util::stream;
use rdkafka::{
    Message, Offset, TopicPartitionList,
    consumer::{Consumer, StreamConsumer},
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord, Producer},
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, timeout_at},
};
use uuid::Uuid;

struct Connection {
    producer: FutureProducer,
    closed: watch::Sender<bool>,
}
struct Pending {
    consumer: StreamConsumer,
    id: String,
    closed: watch::Receiver<bool>,
    deadline: Instant,
    limit: usize,
    finished: bool,
    _permit: OwnedSemaphorePermit,
}
pub struct ClientKafka {
    options: KafkaOptions,
    connection: Mutex<Option<Connection>>,
    requests: Arc<Semaphore>,
}
impl ClientKafka {
    pub fn new(options: KafkaOptions) -> Result<Self, RpcException> {
        options.validate()?;
        let capacity = options.maxInFlight;
        Ok(Self {
            options,
            connection: Mutex::new(None),
            requests: Arc::new(Semaphore::new(capacity)),
        })
    }
    pub fn getResponsePatternName(pattern: &str) -> String {
        format!("{pattern}.reply")
    }
    async fn producer(&self) -> Result<(FutureProducer, watch::Receiver<bool>), RpcException> {
        let mut current = self.connection.lock().await;
        if let Some(existing) = current.as_ref() {
            return Ok((existing.producer.clone(), existing.closed.subscribe()));
        }
        let group = format!("{}-client", self.options.groupId);
        let producer: FutureProducer = self.options.config(&group).create().map_err(kafkaError)?;
        let (closed, signal) = watch::channel(false);
        *current = Some(Connection {
            producer: producer.clone(),
            closed,
        });
        Ok((producer, signal))
    }
    async fn responseConsumer(&self, topic: String) -> Result<StreamConsumer, RpcException> {
        let group = format!("{}-reply-{}", self.options.groupId, Uuid::new_v4());
        let config = self.options.config(&group);
        let (limit, partition) = (self.options.timeout, self.options.replyPartition);
        tokio::task::spawn_blocking(move || {
            let consumer: StreamConsumer = config.create().map_err(kafkaError)?;
            use rdkafka::error::{KafkaError, RDKafkaErrorCode};
            let until = std::time::Instant::now() + limit;
            let remaining = || until.saturating_duration_since(std::time::Instant::now());
            let mut backoff = Duration::from_millis(25);
            // A freshly created partition may not have a leader yet. Only
            // retry metadata lookup, never the application message.
            let (_, high) = loop {
                let result = consumer
                    .fetch_metadata(Some(&topic), remaining())
                    .and_then(|_| consumer.fetch_watermarks(&topic, partition, remaining()));
                match result {
                    Ok(offsets) => break offsets,
                    Err(KafkaError::MetadataFetch(
                        RDKafkaErrorCode::NotLeaderForPartition
                        | RDKafkaErrorCode::LeaderNotAvailable
                        | RDKafkaErrorCode::UnknownTopicOrPartition,
                    )) if remaining() > backoff => {
                        std::thread::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_millis(250));
                    }
                    Err(error) => return Err(kafkaError(error)),
                }
            };
            let mut offsets = TopicPartitionList::new();
            offsets
                .add_partition_offset(&topic, partition, Offset::Offset(high))
                .map_err(kafkaError)?;
            consumer.assign(&offsets).map_err(kafkaError)?;
            Ok(consumer)
        })
        .await
        .map_err(kafkaError)?
    }
}
impl ClientProxy for ClientKafka {
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            deadline(Instant::now() + self.options.timeout, async {
                let (producer, _) = self.producer().await?;
                let limit = self.options.timeout;
                tokio::task::spawn_blocking(move || {
                    producer
                        .client()
                        .fetch_metadata(None, limit)
                        .map(|_| ())
                        .map_err(kafkaError)
                })
                .await
                .map_err(kafkaError)?
            })
            .await
        })
    }
    fn close(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            if let Some(connection) = self.connection.lock().await.take() {
                connection.closed.send_replace(true);
            }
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
            let time = Instant::now() + self.options.timeout;
            let topic = transformPatternToRoute(&pattern);
            validateTopic(&topic)?;
            let responseTopic = Self::getResponsePatternName(&topic);
            validateTopic(&responseTopic)?;
            let mut payload = crate::KafkaRequestSerializer::serialize(
                data,
                metadata,
                self.options.maxPayloadBytes,
            )?;
            let id = Uuid::new_v4().to_string();
            let partition = self.options.replyPartition.to_string();
            let headers = std::mem::take(&mut payload.headers)
                .insert(Header {
                    key: CORRELATION_ID,
                    value: Some(id.as_str()),
                })
                .insert(Header {
                    key: REPLY_TOPIC,
                    value: Some(responseTopic.as_str()),
                })
                .insert(Header {
                    key: REPLY_PARTITION,
                    value: Some(partition.as_str()),
                });
            deadline(time, async {
                let permit = self
                    .requests
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| disconnected())?;
                let (producer, mut closed) = self.producer().await?;
                let consumer = tokio::select! {
                    biased;
                    _ = closed.changed() => return Err(disconnected()),
                    result = async {
                        let consumer = self.responseConsumer(responseTopic).await?;
                        publish(&producer, &topic, &payload, headers, self.options.timeout).await?;
                        Ok::<_, RpcException>(consumer)
                    } => result?,
                };
                Ok(Box::pin(stream::unfold(
                    Pending {
                        consumer,
                        id,
                        closed,
                        deadline: time,
                        limit: self.options.maxPayloadBytes,
                        finished: false,
                        _permit: permit,
                    },
                    nextResponse,
                )) as ResponseStream)
            })
            .await
        })
    }
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let topic = transformPatternToRoute(&pattern);
            validateTopic(&topic)?;
            let mut payload = crate::KafkaRequestSerializer::serialize(
                data,
                metadata,
                self.options.maxPayloadBytes,
            )?;
            let headers = std::mem::take(&mut payload.headers);
            deadline(Instant::now() + self.options.timeout, async {
                let (producer, mut closed) = self.producer().await?;
                tokio::select! {
                    biased;
                    _ = closed.changed() => Err(disconnected()),
                    result = publish(&producer, &topic, &payload, headers, self.options.timeout) => result,
                }
            }).await
        })
    }
}

async fn publish(
    producer: &FutureProducer,
    topic: &str,
    payload: &crate::kafka_request_serializer::KafkaRequest,
    headers: OwnedHeaders,
    timeout: Duration,
) -> Result<(), RpcException> {
    let mut record = FutureRecord::<[u8], [u8]>::to(topic).headers(headers);
    if let Some(key) = payload.key.as_deref() {
        record = record.key(key);
    }
    if let Some(partition) = payload.partition {
        record = record.partition(partition);
    }
    if let Some(timestamp) = payload.timestamp {
        record = record.timestamp(timestamp);
    }
    if let Some(payload) = payload.value.as_deref() {
        record = record.payload(payload);
    }
    producer
        .send(record, timeout)
        .await
        .map(|_| ())
        .map_err(|(error, _)| kafkaError(error))
}
async fn nextResponse(mut pending: Pending) -> Option<(Result<Value, RpcException>, Pending)> {
    if pending.finished {
        return None;
    }
    loop {
        let result = tokio::select! {
            biased;
            _ = pending.closed.changed() => Err(disconnected()),
            result = deadline(pending.deadline, async { pending.consumer.recv().await.map(|message| message.detach()).map_err(kafkaError) }) => result,
        };
        let message = match result {
            Ok(message) => message,
            Err(error) => {
                pending.finished = true;
                return Some((Err(error), pending));
            }
        };
        if headerValue(&message, CORRELATION_ID) != Some(pending.id.as_str()) {
            continue;
        }
        if crate::KafkaParser::getMessageSize(&message) > pending.limit {
            pending.finished = true;
            return Some((
                Err(RpcException::new(
                    "Kafka reply exceeds the configured size limit",
                )),
                pending,
            ));
        }
        if let Some(error) = headerValue(&message, NEST_ERR) {
            pending.finished = true;
            let error = serde_json::from_str::<Value>(error).unwrap_or_else(|_| error.into());
            return Some((Err(RpcException::new(error)), pending));
        }
        pending.finished = headerValue(&message, NEST_IS_DISPOSED).is_some();
        if pending.finished && message.payload().is_none() {
            return None;
        }
        return Some((Ok(fromKafkaPayload(message.payload())), pending));
    }
}
async fn deadline<T>(
    time: Instant,
    task: impl Future<Output = Result<T, RpcException>>,
) -> Result<T, RpcException> {
    timeout_at(time, task)
        .await
        .map_err(|_| RpcException::new("Kafka operation timed out"))?
}
fn disconnected() -> RpcException {
    RpcException::new("Kafka connection closed")
}
