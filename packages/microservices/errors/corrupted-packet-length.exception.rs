#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorruptedPacketLengthException(String);
impl CorruptedPacketLengthException {
    pub fn new(rawContentLength: impl std::fmt::Display) -> Self {
        Self(format!(
            "Corrupted length value \"{rawContentLength}\" supplied in a packet"
        ))
    }
}
impl std::fmt::Display for CorruptedPacketLengthException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for CorruptedPacketLengthException {}
impl From<CorruptedPacketLengthException> for crate::RpcException {
    fn from(e: CorruptedPacketLengthException) -> Self {
        Self::new(e.0)
    }
}
