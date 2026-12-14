#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidJSONFormatException(String);
impl InvalidJSONFormatException {
    pub fn new(err: impl std::fmt::Display, data: impl std::fmt::Display) -> Self {
        Self(format!("Could not parse JSON: {err}\nRequest data: {data}"))
    }
}
impl std::fmt::Display for InvalidJSONFormatException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidJSONFormatException {}
impl From<InvalidJSONFormatException> for crate::RpcException {
    fn from(e: InvalidJSONFormatException) -> Self {
        Self::new(e.0)
    }
}
