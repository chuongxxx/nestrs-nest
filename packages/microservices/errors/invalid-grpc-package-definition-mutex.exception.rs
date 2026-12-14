#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidGrpcPackageDefinitionMutexException(String);
impl InvalidGrpcPackageDefinitionMutexException {
    pub fn new() -> Self {
        Self("Invalid gRPC configuration. Both protoPath and packageDefinition cannot be defined at the same time.".into())
    }
}
impl std::fmt::Display for InvalidGrpcPackageDefinitionMutexException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidGrpcPackageDefinitionMutexException {}
impl From<InvalidGrpcPackageDefinitionMutexException> for crate::RpcException {
    fn from(e: InvalidGrpcPackageDefinitionMutexException) -> Self {
        Self::new(e.0)
    }
}
