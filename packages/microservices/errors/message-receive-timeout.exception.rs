#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageReceiveTimeoutException(String);
impl MessageReceiveTimeoutException {
    pub fn new(bufferedLength: impl std::fmt::Display, timeout: impl std::fmt::Display) -> Self {
        Self(format!(
            "The remote peer did not finish sending a packet within {timeout}ms ({bufferedLength} character(s) buffered)"
        ))
    }
}
impl std::fmt::Display for MessageReceiveTimeoutException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for MessageReceiveTimeoutException {}
impl From<MessageReceiveTimeoutException> for crate::RpcException {
    fn from(e: MessageReceiveTimeoutException) -> Self {
        Self::new(e.0)
    }
}
