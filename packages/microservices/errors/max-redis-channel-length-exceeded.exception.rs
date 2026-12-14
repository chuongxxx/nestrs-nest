#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaxRedisChannelLengthExceededException(String);
impl MaxRedisChannelLengthExceededException {
    pub fn new(length: impl std::fmt::Display, maxLength: impl std::fmt::Display) -> Self {
        Self(format!(
            "The Redis channel length ({length} characters) of a request matched by a wildcard pattern exceeds the maximum allowed {maxLength} characters"
        ))
    }
}
impl std::fmt::Display for MaxRedisChannelLengthExceededException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for MaxRedisChannelLengthExceededException {}
impl From<MaxRedisChannelLengthExceededException> for crate::RpcException {
    fn from(e: MaxRedisChannelLengthExceededException) -> Self {
        Self::new(e.0)
    }
}
