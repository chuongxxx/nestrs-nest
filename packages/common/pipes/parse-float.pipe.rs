use super::{PipeOptions, native_pipe::http_value_pipe};
use crate::{HttpError, HttpValue};

pub type ParseFloatPipeOptions = PipeOptions;
const MESSAGE: &str = "Validation failed (numeric string is expected)";

#[derive(Clone, Default)]
pub struct ParseFloatPipe {
    options: ParseFloatPipeOptions,
}
impl ParseFloatPipe {
    pub fn isNumeric(&self, value: &HttpValue) -> bool {
        parseFinite(value).is_some()
    }
    pub fn new(options: ParseFloatPipeOptions) -> Self {
        Self { options }
    }
    pub fn transform(&self, value: &HttpValue) -> Result<HttpValue, HttpError> {
        if self.options.optionalNull(value) {
            return Ok(value.clone());
        }
        parseFinite(value)
            .map(HttpValue::Number)
            .ok_or_else(|| self.options.error(MESSAGE))
    }
}
pub(super) fn parseFinite(value: &HttpValue) -> Option<f64> {
    let number = match value {
        HttpValue::String(text) => text.parse().ok()?,
        // Nest returns parseFloat(String(value)), normalizing numeric -0.
        HttpValue::Number(value) if *value == 0.0 => 0.0,
        HttpValue::Number(value) => *value,
        HttpValue::Integer(value) => *value as f64,
        HttpValue::Unsigned(value) => *value as f64,
        _ => return None,
    };
    number.is_finite().then_some(number)
}
http_value_pipe!(ParseFloatPipe, MESSAGE);
