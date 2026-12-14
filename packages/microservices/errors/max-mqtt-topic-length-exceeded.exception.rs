#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaxMqttTopicLengthExceededException(String);
impl MaxMqttTopicLengthExceededException {
    pub fn new(length: impl std::fmt::Display, maxLength: impl std::fmt::Display) -> Self {
        Self(format!(
            "The MQTT topic length ({length} bytes) exceeds the maximum allowed {maxLength} bytes"
        ))
    }
}
impl std::fmt::Display for MaxMqttTopicLengthExceededException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for MaxMqttTopicLengthExceededException {}
impl From<MaxMqttTopicLengthExceededException> for crate::RpcException {
    fn from(e: MaxMqttTopicLengthExceededException) -> Self {
        Self::new(e.0)
    }
}
