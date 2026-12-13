use super::{FileValidator, IFile, ParseFileOptions};
use crate::pipes::native_pipe::{NativePipe, TransformFuture, asHttpValue, native_pipe};
use crate::{HttpError, HttpValue, Instance, contracts::pipe::PipeArgumentMetadata};
use std::sync::Arc;

#[derive(Clone, Default)]
pub struct ParseFilePipe {
    options: ParseFileOptions,
}
impl ParseFilePipe {
    pub fn new(options: ParseFileOptions) -> Self {
        Self { options }
    }
    pub async fn transform(&self, mut value: HttpValue) -> Result<HttpValue, HttpError> {
        if Self::thereAreNoFilesIn(&value) {
            if self.options.fileIsRequired {
                return Err(self.options.pipe.error("File is required"));
            }
        } else if !self.options.validators.is_empty() {
            self.validateFilesOrFile(&mut value).await?;
        }
        Ok(value)
    }
    fn thereAreNoFilesIn(value: &HttpValue) -> bool {
        matches!(value, HttpValue::Null)
            || matches!(value, HttpValue::Array(files) if files.is_empty())
            || matches!(value, HttpValue::Object(file) if file.is_empty())
            || matches!(value, HttpValue::Bytes(bytes) if bytes.is_empty())
    }
    async fn validateFilesOrFile(&self, value: &mut HttpValue) -> Result<(), HttpError> {
        // Keep only one content inspection alive per upload and stop at first error.
        if let HttpValue::Array(files) = value {
            for file in files {
                self.validate(file).await?;
            }
            Ok(())
        } else {
            self.validate(value).await
        }
    }
    async fn validate(&self, value: &mut HttpValue) -> Result<(), HttpError> {
        let HttpValue::Object(file) = value else {
            return Err(self.options.pipe.error("Invalid file"));
        };
        for validator in &self.options.validators {
            self.validateOrThrow(file, validator.as_ref()).await?;
        }
        Ok(())
    }
    async fn validateOrThrow(&self, file: &mut IFile, validator: &dyn FileValidator) -> Result<(), HttpError> {
        validator.validate(file).await.map_err(|error| self.options.pipe.error(error))
    }
    pub fn getValidators(&self) -> &[Arc<dyn FileValidator>] {
        &self.options.validators
    }
}
impl NativePipe for ParseFilePipe {
    fn run(self: Arc<Self>, value: Instance, _: PipeArgumentMetadata) -> TransformFuture {
        Box::pin(async move {
            let file =
                asHttpValue(&value).ok_or_else(|| self.options.pipe.error("Invalid file"))?;
            Ok(Arc::new(self.transform(file).await?) as Instance)
        })
    }
}
native_pipe!(ParseFilePipe);
