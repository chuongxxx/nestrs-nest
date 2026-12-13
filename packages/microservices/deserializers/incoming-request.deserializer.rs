use serde_json::{Value, json};
pub struct IncomingRequestDeserializer;
impl IncomingRequestDeserializer {
    pub fn isExternal(value: &Value) -> bool {
        value.get("pattern").is_none() && value.get("data").is_none()
    }
    pub fn mapToSchema(value: Value, channel: Option<&str>) -> Value {
        match channel {
            Some(pattern) => json!({"pattern":pattern,"data":value}),
            None => json!({}),
        }
    }
    pub fn deserialize(value: Value, channel: Option<&str>) -> Value {
        if Self::isExternal(&value) {
            Self::mapToSchema(value, channel)
        } else {
            value
        }
    }
    pub fn fromChannel(bytes: &[u8], channel: &str) -> serde_json::Result<crate::ReadPacket> {
        let raw = serde_json::from_slice(bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(bytes).into_owned()));
        let mut packet = Self::deserialize(raw, Some(channel));
        // A data-only envelope uses the broker channel for dispatch.
        if packet.get("pattern").is_none() {
            packet["pattern"] = channel.into();
        }
        serde_json::from_value(packet)
    }
}
