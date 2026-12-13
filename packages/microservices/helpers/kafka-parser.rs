use rdkafka::{Message, message::Headers};
use serde_json::Value;
pub struct KafkaParser;
impl KafkaParser {
    pub fn decode(value: Option<&[u8]>) -> Value {
        let Some(bytes) = value else {
            return Value::Null;
        };
        match bytes.first() {
            Some(0) => return Value::from(bytes.to_vec()),
            Some(b'{' | b'[') => {
                if let Ok(value) = serde_json::from_slice(bytes) {
                    return value;
                }
            }
            _ => {}
        }
        Value::String(String::from_utf8_lossy(bytes).into_owned())
    }
    pub fn getMessageSize(message: &impl Message) -> usize {
        let mut size = message
            .key()
            .map_or(0, |v| v.len())
            .saturating_add(message.payload().map_or(0, |v| v.len()));
        if let Some(headers) = message.headers() {
            let mut names = std::collections::HashSet::new();
            for h in headers.iter() {
                if names.insert(h.key) {
                    size = size.saturating_add(h.key.encode_utf16().count())
                }
                size = size.saturating_add(h.value.map_or(0, |v| v.len()));
            }
        }
        size
    }
}
