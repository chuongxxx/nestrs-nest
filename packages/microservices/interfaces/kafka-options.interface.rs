use crate::{PacketMetadata, RpcException};
use rdkafka::{
    ClientConfig, Message,
    message::{Header, Headers, OwnedHeaders},
};
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};

pub(crate) const CORRELATION_ID: &str = "kafka_correlationId";
pub(crate) const REPLY_TOPIC: &str = "kafka_replyTopic";
pub(crate) const REPLY_PARTITION: &str = "kafka_replyPartition";
pub(crate) const NEST_ERR: &str = "kafka_nest-err";
pub(crate) const NEST_IS_DISPOSED: &str = "kafka_nest-is-disposed";

#[derive(Clone, Debug)]
pub struct KafkaOptions {
    pub brokers: String,
    pub groupId: String,
    pub timeout: Duration,
    pub maxInFlight: usize,
    pub maxPayloadBytes: usize,
    pub maxBatchSize: usize,
    pub replyPartition: i32,
    pub properties: BTreeMap<String, String>,
}
impl Default for KafkaOptions {
    fn default() -> Self {
        Self {
            brokers: "127.0.0.1:9092".into(),
            groupId: "nestjs".into(),
            timeout: Duration::from_secs(8),
            maxInFlight: 128,
            maxPayloadBytes: 1024 * 1024,
            maxBatchSize: 64,
            replyPartition: 0,
            properties: BTreeMap::new(),
        }
    }
}
impl KafkaOptions {
    pub(crate) fn validate(&self) -> Result<(), RpcException> {
        if self.brokers.is_empty()
            || self.groupId.is_empty()
            || self.timeout.is_zero()
            || self.maxInFlight == 0
            || self.maxInFlight > tokio::sync::Semaphore::MAX_PERMITS
            || self.maxPayloadBytes == 0
            || self.maxBatchSize == 0
            || self.replyPartition < 0
        {
            return Err(RpcException::new("invalid Kafka transport options"));
        }
        Ok(())
    }
    pub(crate) fn config(&self, group: &str) -> ClientConfig {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", &self.brokers)
            .set("auto.offset.reset", "earliest")
            .set("allow.auto.create.topics", "true");
        for (key, value) in &self.properties {
            config.set(key, value);
        }
        config
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false");
        config
    }
}
pub(crate) fn asKafkaPayload(value: Value) -> Option<Vec<u8>> {
    match value {
        Value::Null => None,
        Value::String(data) => Some(data.into_bytes()),
        value => Some(value.to_string().into_bytes()),
    }
}
pub(crate) fn fromKafkaPayload(value: Option<&[u8]>) -> Value {
    crate::KafkaParser::decode(value)
}
pub(crate) fn userHeaders(metadata: PacketMetadata) -> OwnedHeaders {
    metadata
        .into_iter()
        .fold(OwnedHeaders::new(), |headers, (key, value)| {
            if [
                CORRELATION_ID,
                REPLY_TOPIC,
                REPLY_PARTITION,
                NEST_ERR,
                NEST_IS_DISPOSED,
            ]
            .contains(&key.as_str())
            {
                headers
            } else {
                headers.insert(Header {
                    key: &key,
                    value: Some(value.as_str()),
                })
            }
        })
}
pub(crate) fn headerValue<'a>(message: &'a impl Message, key: &str) -> Option<&'a str> {
    message
        .headers()?
        .iter()
        .find(|header| header.key == key)
        .and_then(|header| std::str::from_utf8(header.value?).ok())
}
pub(crate) fn messageMetadata(message: &impl Message) -> PacketMetadata {
    message
        .headers()
        .map(|headers| {
            headers
                .iter()
                .filter_map(|header| {
                    Some((
                        header.key.to_owned(),
                        std::str::from_utf8(header.value?).ok()?.to_owned(),
                    ))
                })
                .collect()
        })
        .unwrap_or_default()
}
pub(crate) fn kafkaError(error: impl std::fmt::Display) -> RpcException {
    RpcException::new(error.to_string())
}
pub(crate) fn validateTopic(topic: &str) -> Result<(), RpcException> {
    if topic.is_empty()
        || topic.len() > 249
        || matches!(topic, "." | "..")
        || !topic
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(RpcException::new("invalid Kafka topic"));
    }
    Ok(())
}
