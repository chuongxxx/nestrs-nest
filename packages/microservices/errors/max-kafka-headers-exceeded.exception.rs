#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaxKafkaHeadersExceededException(String);
impl MaxKafkaHeadersExceededException {
    pub fn new(count: impl std::fmt::Display, maxCount: impl std::fmt::Display) -> Self {
        Self(format!(
            "The Kafka message has {count} header values, which exceeds the maximum allowed {maxCount}"
        ))
    }
}
impl std::fmt::Display for MaxKafkaHeadersExceededException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for MaxKafkaHeadersExceededException {}
impl From<MaxKafkaHeadersExceededException> for crate::RpcException {
    fn from(e: MaxKafkaHeadersExceededException) -> Self {
        Self::new(e.0)
    }
}
