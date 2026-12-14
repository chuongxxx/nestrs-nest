#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidMessageException(String);
impl InvalidMessageException {
    pub fn new() -> Self {
        Self("The invalid data or message pattern (undefined/null)".into())
    }
}
impl std::fmt::Display for InvalidMessageException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidMessageException {}
impl From<InvalidMessageException> for crate::RpcException {
    fn from(e: InvalidMessageException) -> Self {
        Self::new(e.0)
    }
}
