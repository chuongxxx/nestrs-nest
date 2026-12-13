use super::runtime_exception::RuntimeException;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownExportException(pub RuntimeException);
impl UnknownExportException {
    pub fn new(token: &str, moduleName: &str) -> Self {
        Self(RuntimeException::new(
            crate::errors::messages::UNKNOWN_EXPORT_MESSAGE(token, moduleName),
        ))
    }
}
impl std::fmt::Display for UnknownExportException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for UnknownExportException {}
