#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainTimeoutException(String);
impl DrainTimeoutException {
    pub fn new(bufferedBytes: impl std::fmt::Display, timeout: impl std::fmt::Display) -> Self {
        Self(format!(
            "The remote peer is not reading its responses: {bufferedBytes} byte(s) are queued for it and none of them were written out in the last {timeout}ms"
        ))
    }
}
impl std::fmt::Display for DrainTimeoutException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for DrainTimeoutException {}
impl From<DrainTimeoutException> for crate::RpcException {
    fn from(e: DrainTimeoutException) -> Self {
        Self::new(e.0)
    }
}
