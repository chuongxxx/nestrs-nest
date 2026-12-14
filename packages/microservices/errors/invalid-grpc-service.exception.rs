#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidGrpcServiceException(String);
impl InvalidGrpcServiceException {
    pub fn new(name: impl std::fmt::Display) -> Self {
        Self(format!(
            "The invalid gRPC service (service \"{name}\" not found)"
        ))
    }
}
impl std::fmt::Display for InvalidGrpcServiceException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidGrpcServiceException {}
impl From<InvalidGrpcServiceException> for crate::RpcException {
    fn from(e: InvalidGrpcServiceException) -> Self {
        Self::new(e.0)
    }
}
