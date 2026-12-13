use serde_json::{Value, json};
pub struct IncomingResponseDeserializer;
impl IncomingResponseDeserializer {
    pub fn isExternal(value: &Value) -> bool {
        let Some(map) = value.as_object() else {
            return true;
        };
        map.is_empty()
            || map.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "id" | "err" | "response" | "isDisposed" | "status"
                )
            })
    }
    pub fn mapToSchema(value: Value) -> Value {
        let mut packet = json!({"isDisposed":true});
        if let Some(id) = value.get("id") {
            packet["id"] = id.clone();
        } else if value.is_null() || value == false || value == "" || value.as_f64() == Some(0.0) {
            packet["id"] = value.clone();
        }
        packet["response"] = value;
        packet
    }
    pub fn deserialize(value: Value) -> Value {
        if Self::isExternal(&value) {
            Self::mapToSchema(value)
        } else {
            value
        }
    }
    pub fn fromBytes(bytes: &[u8]) -> serde_json::Result<crate::WritePacket> {
        serde_json::from_value(Self::deserialize(serde_json::from_slice(bytes)?))
    }
}
