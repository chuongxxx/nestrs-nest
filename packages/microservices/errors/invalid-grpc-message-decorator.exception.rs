#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidGrpcDecoratorException(String);
impl InvalidGrpcDecoratorException {
    pub fn new(rpc: impl std::fmt::Display, service: impl std::fmt::Display) -> Self {
        Self(format!(
            "The invalid gRPC decorator (method \"{rpc}\" in service \"{service}\")"
        ))
    }
}
impl std::fmt::Display for InvalidGrpcDecoratorException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidGrpcDecoratorException {}
impl From<InvalidGrpcDecoratorException> for crate::RpcException {
    fn from(e: InvalidGrpcDecoratorException) -> Self {
        Self::new(e.0)
    }
}
