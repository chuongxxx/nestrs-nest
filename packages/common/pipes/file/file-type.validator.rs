use super::{FileErrorMessage, FileValidationFuture, FileValidator, FileValidatorContext, IFile};
use crate::HttpValue;
use regex::Regex;

#[derive(Clone, Debug)]
pub enum FileType {
    Mime(String),
    Pattern(Regex),
}
impl From<&str> for FileType {
    fn from(value: &str) -> Self {
        Self::Mime(value.to_owned())
    }
}
impl From<String> for FileType {
    fn from(value: String) -> Self {
        Self::Mime(value)
    }
}
impl From<Regex> for FileType {
    fn from(value: Regex) -> Self {
        Self::Pattern(value)
    }
}
impl FileType {
    fn matches(&self, mime: &str) -> bool {
        match self {
            Self::Mime(expected) => {
                if expected == mime {
                    return true;
                }
                // Rust regex has no lookahead. Consume the delimiter when only
                // testing existence, so "audio/wav" cannot match "audio/wavpack".
                let pattern = if expected
                    .as_bytes()
                    .last()
                    .is_some_and(u8::is_ascii_alphanumeric)
                {
                    format!(r"(?:{expected})(?:[^A-Za-z0-9_-]|$)")
                } else {
                    expected.clone()
                };
                Regex::new(&pattern).is_ok_and(|pattern| pattern.is_match(mime))
            }
            Self::Pattern(pattern) => pattern.is_match(mime),
        }
    }
    fn label(&self) -> &str {
        match self {
            Self::Mime(expected) => expected,
            Self::Pattern(pattern) => pattern.as_str(),
        }
    }
}

#[derive(Clone)]
pub struct FileTypeValidatorOptions {
    pub fileType: FileType,
    pub errorMessage: Option<FileErrorMessage<Self>>,
    pub skipMagicNumbersValidation: bool,
    pub fallbackToMimetype: bool,
    pub overrideMimeType: bool,
    pub replaceMimetype: bool,
}
impl FileTypeValidatorOptions {
    pub fn new(fileType: impl Into<FileType>) -> Self {
        Self {
            fileType: fileType.into(),
            errorMessage: None,
            skipMagicNumbersValidation: false,
            fallbackToMimetype: false,
            overrideMimeType: false,
            replaceMimetype: false,
        }
    }
}
pub struct FileTypeValidator {
    pub validationOptions: FileTypeValidatorOptions,
}
impl FileTypeValidator {
    fn matchesFileType(&self, mime: &str) -> bool {
        self.validationOptions.fileType.matches(mime)
    }
    pub fn new(options: FileTypeValidatorOptions) -> Self {
        Self {
            validationOptions: options,
        }
    }
    pub async fn isValid(&self, file: Option<&mut IFile>) -> bool {
        file.is_some_and(|file| self.inspect(file).is_ok())
    }
    pub fn buildErrorMessage(&self, file: Option<&IFile>) -> String {
        let config = &self.validationOptions;
        if let Some(message) = &config.errorMessage {
            return message(FileValidatorContext { file, config });
        }
        let expected = config.fileType.label();
        if let Some(file) = file
            && let Some(HttpValue::String(declared)) = file.get("mimetype")
            && !declared.is_empty()
        {
            let mismatch = |mime: &str| {
                format!(
                    "Validation failed (current file type is {mime}, expected type is {expected})"
                )
            };
            if config.skipMagicNumbersValidation {
                return mismatch(declared);
            }
            if let Some(HttpValue::Bytes(buffer)) = file.get("buffer") {
                if let Some(detected) = infer::get(buffer) {
                    return mismatch(detected.mime_type());
                }
                if !config.fallbackToMimetype {
                    return format!(
                        "Validation failed (file type could not be detected from its content; expected type is {expected})"
                    );
                }
            } else if !config.fallbackToMimetype {
                return format!(
                    "Validation failed (file buffer is not available; file type validation could not be performed; expected type is {expected})"
                );
            }
            return format!(
                "{} - magic number detection failed, used mimetype fallback",
                mismatch(declared)
            );
        }
        format!("Validation failed (expected type is {expected})")
    }
    fn inspect(&self, file: &mut IFile) -> Result<(), String> {
        let config = &self.validationOptions;
        let expected = config.fileType.label();
        let Some(HttpValue::String(declared)) = file.get("mimetype") else {
            return Err(format!("Validation failed (expected type is {expected})"));
        };
        let mismatch = |actual: &str| {
            format!(
                "Validation failed (current file type is {actual}, expected type is {expected})"
            )
        };
        if config.skipMagicNumbersValidation {
            return self
                .matchesFileType(declared)
                .then_some(())
                .ok_or_else(|| mismatch(declared));
        }
        let buffer = match file.get("buffer") {
            Some(HttpValue::Bytes(bytes)) => Some(bytes.as_slice()),
            _ => None,
        };
        if let Some(detected) = buffer.and_then(infer::get) {
            let actual = detected.mime_type();
            if config.overrideMimeType || config.replaceMimetype {
                file.insert("mimetype".into(), HttpValue::String(actual.to_owned()));
            }
            return self
                .matchesFileType(actual)
                .then_some(())
                .ok_or_else(|| mismatch(actual));
        }
        if config.fallbackToMimetype {
            return self.matchesFileType(declared).then_some(()).ok_or_else(|| {
                format!(
                    "{} - magic number detection failed, used mimetype fallback",
                    mismatch(declared)
                )
            });
        }
        if buffer.is_none() {
            Err(format!(
                "Validation failed (file buffer is not available; file type validation could not be performed; expected type is {expected})"
            ))
        } else {
            Err(format!(
                "Validation failed (file type could not be detected from its content; expected type is {expected})"
            ))
        }
    }
}
impl FileValidator for FileTypeValidator {
    fn isValid<'a>(
        &'a self,
        file: Option<&'a mut IFile>,
    ) -> std::pin::Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        Box::pin(self.isValid(file))
    }
    fn buildErrorMessage(&self, file: Option<&IFile>) -> String {
        self.buildErrorMessage(file)
    }
    // Use a single inspection when validating a request, including on failure.
    fn validate<'a>(&'a self, file: &'a mut IFile) -> FileValidationFuture<'a> {
        Box::pin(async move {
            self.inspect(file)
                .map_err(|error| match &self.validationOptions.errorMessage {
                    Some(message) => message(FileValidatorContext {
                        file: Some(file),
                        config: &self.validationOptions,
                    }),
                    None => error,
                })
        })
    }
}
