#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmptyResponseException(String);
impl EmptyResponseException {
    pub fn new(pattern: impl std::fmt::Display) -> Self {
        Self(format!(
            "Empty response. There are no subscribers listening to that message (\"{pattern}\")"
        ))
    }
}
impl std::fmt::Display for EmptyResponseException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for EmptyResponseException {}
impl From<EmptyResponseException> for crate::RpcException {
    fn from(e: EmptyResponseException) -> Self {
        Self::new(e.0)
    }
}
