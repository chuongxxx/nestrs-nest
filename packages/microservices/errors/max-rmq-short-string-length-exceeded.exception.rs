#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaxRmqShortStringLengthExceededException(String);
impl MaxRmqShortStringLengthExceededException {
    pub fn new(
        field: impl std::fmt::Display,
        length: impl std::fmt::Display,
        maxLength: impl std::fmt::Display,
    ) -> Self {
        Self(format!(
            "The RMQ {field} length ({length} bytes) exceeds the maximum allowed {maxLength} bytes"
        ))
    }
}
impl std::fmt::Display for MaxRmqShortStringLengthExceededException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for MaxRmqShortStringLengthExceededException {}
impl From<MaxRmqShortStringLengthExceededException> for crate::RpcException {
    fn from(e: MaxRmqShortStringLengthExceededException) -> Self {
        Self::new(e.0)
    }
}
