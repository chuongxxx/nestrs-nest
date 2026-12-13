use super::{PipeOptions, native_pipe::http_value_pipe};
use crate::{HttpError, HttpValue};

pub type ParseIntPipeOptions = PipeOptions;
const MESSAGE: &str = "Validation failed (numeric string is expected)";

#[derive(Clone, Default)]
pub struct ParseIntPipe {
    options: ParseIntPipeOptions,
}
impl ParseIntPipe {
    pub fn new(options: ParseIntPipeOptions) -> Self {
        Self { options }
    }
    pub fn transform(&self, value: &HttpValue) -> Result<HttpValue, HttpError> {
        if self.options.optionalNull(value) {
            return Ok(value.clone());
        }
        Self::parse_integer(value)
            .map(HttpValue::Number)
            .ok_or_else(|| self.options.error(MESSAGE))
    }
    pub fn isNumeric(&self, value: &HttpValue) -> bool {
        Self::parse_integer(value).is_some()
    }
    fn parse_integer(value: &HttpValue) -> Option<f64> {
        let parsed = match value {
            HttpValue::String(text) => {
                let digits = text.strip_prefix('-').unwrap_or(text);
                if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                    return None;
                }
                text.parse::<f64>().ok()
            }
            // String(-0) is "0" in JavaScript. A literal "-0" string, however,
            // retains the sign when passed through parseInt.
            HttpValue::Number(value) if *value == 0.0 => Some(0.0),
            HttpValue::Number(value) if value.fract() == 0.0 && value.abs() < 1e21 => Some(*value),
            HttpValue::Integer(value) => Some(*value as f64),
            HttpValue::Unsigned(value) => Some(*value as f64),
            _ => None,
        };
        parsed.filter(|value| value.is_finite())
    }
}
http_value_pipe!(ParseIntPipe, MESSAGE);
