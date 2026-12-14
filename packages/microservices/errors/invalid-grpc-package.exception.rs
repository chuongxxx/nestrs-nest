#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidGrpcPackageException(String);
impl InvalidGrpcPackageException {
    pub fn new(name: impl std::fmt::Display) -> Self {
        Self(format!(
            "The invalid gRPC package (package \"{name}\" not found)"
        ))
    }
}
impl std::fmt::Display for InvalidGrpcPackageException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidGrpcPackageException {}
impl From<InvalidGrpcPackageException> for crate::RpcException {
    fn from(e: InvalidGrpcPackageException) -> Self {
        Self::new(e.0)
    }
}
