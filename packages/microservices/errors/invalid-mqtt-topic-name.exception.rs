#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidMqttTopicNameException(String);
impl InvalidMqttTopicNameException {
    pub fn new() -> Self {
        Self("The MQTT topic name must not contain the wildcard characters \"+\" and \"#\", nor the null character".into())
    }
}
impl std::fmt::Display for InvalidMqttTopicNameException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidMqttTopicNameException {}
impl From<InvalidMqttTopicNameException> for crate::RpcException {
    fn from(e: InvalidMqttTopicNameException) -> Self {
        Self::new(e.0)
    }
}
