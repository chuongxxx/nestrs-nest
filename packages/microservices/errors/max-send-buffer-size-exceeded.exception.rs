#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaxSendBufferSizeExceededException(String);
impl MaxSendBufferSizeExceededException {
    pub fn new(
        bufferedBytes: impl std::fmt::Display,
        maxBufferSize: impl std::fmt::Display,
    ) -> Self {
        Self(format!(
            "The remote peer is not reading its responses: {bufferedBytes} byte(s) are queued for it, which exceeds the maximum allowed {maxBufferSize}"
        ))
    }
}
impl std::fmt::Display for MaxSendBufferSizeExceededException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for MaxSendBufferSizeExceededException {}
impl From<MaxSendBufferSizeExceededException> for crate::RpcException {
    fn from(e: MaxSendBufferSizeExceededException) -> Self {
        Self::new(e.0)
    }
}
