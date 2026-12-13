use super::IFile;
use std::{future::Future, pin::Pin};
pub type FileValidationFuture<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;
pub trait FileValidator: Send + Sync {
    fn isValid<'a>(
        &'a self,
        file: Option<&'a mut IFile>,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>>;
    fn buildErrorMessage(&self, file: Option<&IFile>) -> String;
    fn validate<'a>(&'a self, file: &'a mut IFile) -> FileValidationFuture<'a> {
        Box::pin(async move {
            if self.isValid(Some(file)).await {
                Ok(())
            } else {
                Err(self.buildErrorMessage(Some(file)))
            }
        })
    }
}
