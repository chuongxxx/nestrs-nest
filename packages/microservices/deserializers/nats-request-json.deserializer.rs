use serde_json::Value;
pub struct NatsRequestJSONDeserializer;
impl NatsRequestJSONDeserializer {
    pub fn isReply(value: &Value) -> bool {
        !crate::IncomingResponseDeserializer::isExternal(value)
            && value.get("id").is_some()
            && ["response", "err", "isDisposed"]
                .iter()
                .any(|key| value.get(*key).is_some())
    }
}
