use super::{PipeOptions, native_pipe::http_value_pipe};
use crate::{HttpError, HttpValue};

pub type ParseBoolPipeOptions = PipeOptions;
const MESSAGE: &str = "Validation failed (boolean string is expected)";

#[derive(Clone, Default)]
pub struct ParseBoolPipe {
    options: ParseBoolPipeOptions,
}
impl ParseBoolPipe {
    pub fn new(options: ParseBoolPipeOptions) -> Self {
        Self { options }
    }
    pub fn transform(&self, value: &HttpValue) -> Result<HttpValue, HttpError> {
        if self.options.optionalNull(value) {
            Ok(value.clone())
        } else if self.isTrue(value) {
            Ok(HttpValue::Bool(true))
        } else if self.isFalse(value) {
            Ok(HttpValue::Bool(false))
        } else {
            Err(self.options.error(MESSAGE))
        }
    }
    pub fn isTrue(&self, value: &HttpValue) -> bool {
        matches!(value, HttpValue::Bool(true)) || matches!(value, HttpValue::String(s) if s == "true")
    }
    pub fn isFalse(&self, value: &HttpValue) -> bool {
        matches!(value, HttpValue::Bool(false)) || matches!(value, HttpValue::String(s) if s == "false")
    }
}
http_value_pipe!(ParseBoolPipe, MESSAGE);
