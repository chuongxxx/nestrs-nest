use super::{
    FileTypeValidator, FileTypeValidatorOptions, FileValidator, MaxFileSizeValidator,
    MaxFileSizeValidatorOptions, ParseFileOptions, ParseFilePipe,
};
use std::sync::Arc;
#[derive(Default)]
pub struct ParseFilePipeBuilder {
    validators: Vec<Arc<dyn FileValidator>>,
}
impl ParseFilePipeBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn addMaxSizeValidator(&mut self, options: MaxFileSizeValidatorOptions) -> &mut Self {
        self.addValidator(MaxFileSizeValidator::new(options))
    }
    pub fn addFileTypeValidator(&mut self, options: FileTypeValidatorOptions) -> &mut Self {
        self.addValidator(FileTypeValidator::new(options))
    }
    pub fn addValidator(&mut self, validator: impl FileValidator + 'static) -> &mut Self {
        self.validators.push(Arc::new(validator));
        self
    }
    pub fn build(&mut self, mut options: ParseFileOptions) -> ParseFilePipe {
        options.validators = std::mem::take(&mut self.validators);
        ParseFilePipe::new(options)
    }
}
