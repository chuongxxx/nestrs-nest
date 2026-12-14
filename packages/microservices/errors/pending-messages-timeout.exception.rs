#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingMessagesTimeoutException(String);
impl PendingMessagesTimeoutException {
    pub fn new(bufferedLength: impl std::fmt::Display, timeout: impl std::fmt::Display) -> Self {
        Self(format!(
            "The remote peer has too many messages being handled: reading from it was suspended and none of them settled in the last {timeout}ms ({bufferedLength} character(s) waiting)"
        ))
    }
}
impl std::fmt::Display for PendingMessagesTimeoutException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for PendingMessagesTimeoutException {}
impl From<PendingMessagesTimeoutException> for crate::RpcException {
    fn from(e: PendingMessagesTimeoutException) -> Self {
        Self::new(e.0)
    }
}
