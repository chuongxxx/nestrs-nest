#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidKafkaClientTopicException(String);
impl InvalidKafkaClientTopicException {
    pub fn new(topic: impl std::fmt::Display) -> Self {
        Self(format!(
            "The client consumer did not subscribe to the corresponding reply topic ({topic})."
        ))
    }
}
impl std::fmt::Display for InvalidKafkaClientTopicException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidKafkaClientTopicException {}
impl From<InvalidKafkaClientTopicException> for crate::RpcException {
    fn from(e: InvalidKafkaClientTopicException) -> Self {
        Self::new(e.0)
    }
}
