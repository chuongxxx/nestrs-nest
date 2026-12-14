use crate::{PacketMetadata, RpcException};
use rdkafka::{
    ClientConfig, Message,
    message::{Header, Headers, OwnedHeaders},
};
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};

pub use crate::enums::kafka_headers::*;

#[derive(Clone)]
pub struct KafkaOAuthToken {
    pub value: String,
    pub principalName: String,
    pub expiresAtMs: i64,
}

pub type KafkaOAuthProvider = std::sync::Arc<
    dyn Fn() -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<KafkaOAuthToken, RpcException>> + Send>,
        > + Send
        + Sync,
>;
#[derive(Clone)]
pub struct KafkaOptions {
    pub brokers: String,
    pub groupId: String,
    pub timeout: Duration,
    pub maxInFlight: usize,
    pub maxPayloadBytes: usize,
    pub maxBatchSize: usize,
    pub replyPartition: i32,
    pub oauthBearerProvider: Option<KafkaOAuthProvider>,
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
            oauthBearerProvider: None,
            properties: BTreeMap::new(),
        }
    }
}
impl KafkaOptions {
    pub(crate) fn validate(&self) -> Result<(), RpcException> {
        if self.oauthBearerProvider.is_some() {
            if !cfg!(feature = "kafka-tls") {
                return Err(RpcException::new(
                    "Kafka OAuthBearer requires the kafka-tls feature",
                ));
            }
            let protocol = self.properties.get("security.protocol");
            let mechanism = self
                .properties
                .get("sasl.mechanism")
                .or_else(|| self.properties.get("sasl.mechanisms"));
            if protocol.is_some_and(|s| {
                !s.eq_ignore_ascii_case("SASL_SSL") && !s.eq_ignore_ascii_case("SASL_PLAINTEXT")
            }) || mechanism.is_some_and(|s| !s.eq_ignore_ascii_case("OAUTHBEARER"))
            {
                return Err(RpcException::new(
                    "OAuth provider requires OAUTHBEARER over a SASL connection",
                ));
            }
        }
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
    pub(crate) fn security_properties(&self) -> BTreeMap<String, String> {
        let mut properties = self.properties.clone();
        if self.oauthBearerProvider.is_some() {
            properties
                .entry("security.protocol".into())
                .or_insert_with(|| "SASL_SSL".into());
            properties.insert("sasl.mechanism".into(), "OAUTHBEARER".into());
        }
        properties
    }
    pub(crate) fn config(&self, group: &str) -> ClientConfig {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", &self.brokers)
            .set("auto.offset.reset", "earliest")
            .set("allow.auto.create.topics", "true");
        for (key, value) in self.security_properties() {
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
                crate::enums::kafka_headers::NEST_NO_RESPONSE,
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
    crate::toPacketMetadata(
        message
            .headers()
            .into_iter()
            .flat_map(|h| h.iter())
            .map(|h| (h.key, h.value.and_then(|v| std::str::from_utf8(v).ok()))),
    )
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

impl std::fmt::Debug for KafkaOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaOptions")
            .field("groupId", &self.groupId)
            .field("timeout", &self.timeout)
            .field(
                "property_names",
                &self.properties.keys().collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}
