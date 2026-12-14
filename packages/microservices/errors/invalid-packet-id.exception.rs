#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidPacketIdException(String);
impl InvalidPacketIdException {
    pub fn new(maxLength: impl std::fmt::Display) -> Self {
        Self(format!(
            "The packet id must be a number or a string of at most {maxLength} characters"
        ))
    }
}
impl std::fmt::Display for InvalidPacketIdException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidPacketIdException {}
impl From<InvalidPacketIdException> for crate::RpcException {
    fn from(e: InvalidPacketIdException) -> Self {
        Self::new(e.0)
    }
}
