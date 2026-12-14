#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidProtoDefinitionException(String);
impl InvalidProtoDefinitionException {
    pub fn new(path: impl std::fmt::Display) -> Self {
        Self(format!(
            "The invalid .proto definition (file at \"{path}\" not found)"
        ))
    }
}
impl std::fmt::Display for InvalidProtoDefinitionException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidProtoDefinitionException {}
impl From<InvalidProtoDefinitionException> for crate::RpcException {
    fn from(e: InvalidProtoDefinitionException) -> Self {
        Self::new(e.0)
    }
}
