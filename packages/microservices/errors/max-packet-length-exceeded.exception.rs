#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaxPacketLengthExceededException(String);
impl MaxPacketLengthExceededException {
    pub fn new(length: impl std::fmt::Display) -> Self {
        Self(format!(
            "The packet length ({length}) exceeds the maximum allowed length"
        ))
    }
}
impl std::fmt::Display for MaxPacketLengthExceededException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for MaxPacketLengthExceededException {}
impl From<MaxPacketLengthExceededException> for crate::RpcException {
    fn from(e: MaxPacketLengthExceededException) -> Self {
        Self::new(e.0)
    }
}
