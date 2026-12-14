#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidGrpcPackageDefinitionMissingPackageDefinitionException(String);
impl InvalidGrpcPackageDefinitionMissingPackageDefinitionException {
    pub fn new() -> Self {
        Self("Invalid gRPC configuration. protoPath or packageDefinition must be defined.".into())
    }
}
impl std::fmt::Display for InvalidGrpcPackageDefinitionMissingPackageDefinitionException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidGrpcPackageDefinitionMissingPackageDefinitionException {}
impl From<InvalidGrpcPackageDefinitionMissingPackageDefinitionException> for crate::RpcException {
    fn from(e: InvalidGrpcPackageDefinitionMissingPackageDefinitionException) -> Self {
        Self::new(e.0)
    }
}
