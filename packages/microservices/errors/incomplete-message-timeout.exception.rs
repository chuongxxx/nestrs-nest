#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompleteMessageTimeoutException(String);
impl IncompleteMessageTimeoutException {
    pub fn new(bufferedLength: impl std::fmt::Display, timeout: impl std::fmt::Display) -> Self {
        Self(format!(
            "The remote peer stopped sending in the middle of a packet ({bufferedLength} character(s) buffered) and did not send anything for {timeout}ms"
        ))
    }
}
impl std::fmt::Display for IncompleteMessageTimeoutException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for IncompleteMessageTimeoutException {}
impl From<IncompleteMessageTimeoutException> for crate::RpcException {
    fn from(e: IncompleteMessageTimeoutException) -> Self {
        Self::new(e.0)
    }
}
