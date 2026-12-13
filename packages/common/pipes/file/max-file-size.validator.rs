use super::{FileErrorMessage, FileValidator, FileValidatorContext, IFile};
use crate::HttpValue;

#[derive(Clone)]
pub struct MaxFileSizeValidatorOptions {
    pub maxSize: u64,
    pub errorMessage: Option<FileErrorMessage<Self>>,
}
impl MaxFileSizeValidatorOptions {
    pub fn withMessage(mut self, message: impl Fn(u64) -> String + Send + Sync + 'static) -> Self {
        if self.errorMessage.is_none() {
            self.errorMessage = Some(std::sync::Arc::new(move |ctx| message(ctx.config.maxSize)));
        }
        self
    }
    pub fn new(maxSize: u64) -> Self {
        Self {
            maxSize,
            errorMessage: None,
        }
    }
}
pub struct MaxFileSizeValidator {
    pub validationOptions: MaxFileSizeValidatorOptions,
}
impl MaxFileSizeValidator {
    pub fn new(options: MaxFileSizeValidatorOptions) -> Self {
        Self {
            validationOptions: options,
        }
    }
    pub fn isValid(&self, file: Option<&IFile>) -> bool {
        file.is_none_or(|file| size(file).is_some_and(|size| size < self.validationOptions.maxSize))
    }
    pub fn buildErrorMessage(&self, file: Option<&IFile>) -> String {
        let config = &self.validationOptions;
        if let Some(message) = &config.errorMessage {
            return message(FileValidatorContext { file, config });
        }
        if let Some(size) = file.and_then(size).filter(|size| *size != 0) {
            format!(
                "Validation failed (current file size is {size}, expected size is less than {})",
                config.maxSize
            )
        } else {
            format!(
                "Validation failed (expected size is less than {})",
                config.maxSize
            )
        }
    }
}
impl FileValidator for MaxFileSizeValidator {
    fn isValid<'a>(
        &'a self,
        file: Option<&'a mut IFile>,
    ) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        Box::pin(async move { self.isValid(file.as_deref()) })
    }
    fn buildErrorMessage(&self, file: Option<&IFile>) -> String {
        self.buildErrorMessage(file)
    }
}
fn size(file: &IFile) -> Option<u64> {
    match file.get("size")? {
        HttpValue::Integer(size) => u64::try_from(*size).ok(),
        HttpValue::Unsigned(size) => Some(*size),
        HttpValue::Number(size)
            if size.fract() == 0.0 && (0.0..=9_007_199_254_740_991.0).contains(size) =>
        {
            Some(*size as u64)
        }
        _ => None,
    }
}
