use crate::{
    PacketMetadata, RpcException,
    interfaces::kafka_options::{
        CORRELATION_ID, NEST_ERR, NEST_IS_DISPOSED, REPLY_PARTITION, REPLY_TOPIC, asKafkaPayload,
        userHeaders,
    },
};
use rdkafka::message::{Header, OwnedHeaders};
use serde_json::Value;
pub struct KafkaRequest {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub partition: Option<i32>,
    pub timestamp: Option<i64>,
    pub headers: OwnedHeaders,
}
pub struct KafkaRequestSerializer;
impl KafkaRequestSerializer {
    pub fn encode(value: Value) -> Option<Vec<u8>> {
        asKafkaPayload(value)
    }
    pub fn serialize(
        mut data: Value,
        metadata: PacketMetadata,
        limit: usize,
    ) -> Result<KafkaRequest, RpcException> {
        let envelope = data.as_object().is_some_and(|map| {
            (map.contains_key("key") || map.contains_key("value"))
                && map.keys().all(|k| {
                    matches!(
                        k.as_str(),
                        "key" | "value" | "partition" | "headers" | "timestamp"
                    )
                })
        });
        let mut count = metadata.len();
        let mut size = metadata
            .iter()
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>();
        let mut headers = userHeaders(metadata);
        let mut key = None;
        let mut partition = None;
        let mut timestamp = None;
        if envelope {
            let map = data.as_object_mut().unwrap();
            key = map.remove("key").and_then(Self::encode);
            if let Some(v) = map.get("partition").filter(|v| !v.is_null()) {
                partition = Some(
                    v.as_u64()
                        .and_then(|p| i32::try_from(p).ok())
                        .ok_or_else(|| RpcException::new("Invalid Kafka partition"))?,
                );
            }
            if let Some(v) = map.get("timestamp").filter(|v| !v.is_null()) {
                timestamp = Some(
                    v.as_i64()
                        .or_else(|| v.as_str()?.parse().ok())
                        .ok_or_else(|| RpcException::new("Invalid Kafka timestamp"))?,
                );
            }
            if let Some(Value::Object(entries)) = map.remove("headers") {
                for (name, raw) in entries {
                    let values = match raw {
                        Value::Array(items) => items,
                        item => vec![item],
                    };
                    count = count.saturating_add(values.len());
                    if count > 10000 {
                        return Err(
                            crate::MaxKafkaHeadersExceededException::new(count, 10000).into()
                        );
                    }
                    if [
                        CORRELATION_ID,
                        REPLY_TOPIC,
                        REPLY_PARTITION,
                        NEST_ERR,
                        NEST_IS_DISPOSED,
                        crate::enums::kafka_headers::NEST_NO_RESPONSE,
                    ]
                    .contains(&name.as_str())
                    {
                        continue;
                    }
                    size = size.saturating_add(name.len());
                    for v in values {
                        let bytes = Self::encode(v);
                        size = size.saturating_add(bytes.as_ref().map_or(0, Vec::len));
                        headers = headers.insert(Header {
                            key: &name,
                            value: bytes.as_deref(),
                        });
                    }
                }
            }
            data = map.remove("value").unwrap_or(Value::Null);
        }
        if count > 10000 {
            return Err(crate::MaxKafkaHeadersExceededException::new(count, 10000).into());
        }
        let value = Self::encode(data);
        if size
            .saturating_add(key.as_ref().map_or(0, Vec::len))
            .saturating_add(value.as_ref().map_or(0, Vec::len))
            > limit
        {
            return Err(RpcException::new(
                "Kafka packet exceeds the configured size limit",
            ));
        }
        Ok(KafkaRequest {
            key,
            value,
            headers,
            partition,
            timestamp,
        })
    }
}
