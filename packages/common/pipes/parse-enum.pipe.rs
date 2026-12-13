use super::{PipeOptions, native_pipe::http_value_pipe};
use crate::{HttpError, HttpValue};

pub type ParseEnumPipeOptions = PipeOptions;
const MESSAGE: &str = "Validation failed (enum string is expected)";

#[derive(Clone, Default)]
pub struct ParseEnumPipe {
    values: Vec<HttpValue>,
    options: ParseEnumPipeOptions,
}
impl ParseEnumPipe {
    pub fn new(values: impl IntoIterator<Item = HttpValue>, options: ParseEnumPipeOptions) -> Self {
        Self {
            values: values.into_iter().collect(),
            options,
        }
    }

    pub fn fromEnum(
        enum_type: &std::collections::BTreeMap<String, HttpValue>,
        options: ParseEnumPipeOptions,
    ) -> Self {
        Self::new(Self::computeEnumValues(enum_type), options)
    }
    pub(super) fn numericString(value: &HttpValue) -> Option<String> {
        match value {
            HttpValue::Number(n) if *n == 0.0 => Some("0".into()),
            HttpValue::Number(n) if n.is_finite() && (n.abs() >= 1e21 || n.abs() < 1e-6) => {
                let scientific = format!("{n:e}");
                Some(if n.abs() >= 1e21 {
                    scientific.replace('e', "e+")
                } else {
                    scientific
                })
            }
            HttpValue::Number(n) if n.is_infinite() => Some(
                if n.is_sign_positive() {
                    "Infinity"
                } else {
                    "-Infinity"
                }
                .into(),
            ),
            HttpValue::Number(n) => Some(n.to_string()),
            HttpValue::Integer(n) => Some(n.to_string()),
            HttpValue::Unsigned(n) => Some(n.to_string()),
            _ => None,
        }
    }
    pub fn computeEnumValues(
        enum_type: &std::collections::BTreeMap<String, HttpValue>,
    ) -> Vec<HttpValue> {
        enum_type
            .iter()
            .filter_map(|(key, value)| {
                if let HttpValue::String(name) = value
                    && enum_type.get(name).and_then(Self::numericString).as_ref() == Some(key)
                {
                    return None;
                }
                Some(value.clone())
            })
            .collect()
    }
    pub fn transform(&self, value: &HttpValue) -> Result<HttpValue, HttpError> {
        if self.options.optionalNull(value) {
            return Ok(value.clone());
        }
        self.toEnumValue(value)
            .ok_or_else(|| self.options.error(MESSAGE))
    }
    pub fn isEnum(&self, value: &HttpValue) -> bool {
        self.toEnumValue(value).is_some()
    }
    pub fn toEnumValue(&self, value: &HttpValue) -> Option<HttpValue> {
        if self.values.contains(value) {
            return Some(value.clone());
        }
        let text = match value {
            HttpValue::String(s) => s.clone(),
            _ => Self::numericString(value)?,
        };
        self.values
            .iter()
            .find(|candidate| Self::numericString(candidate).as_ref() == Some(&text))
            .cloned()
    }
    pub fn getEnumValues(&self) -> &[HttpValue] {
        &self.values
    }
}
http_value_pipe!(ParseEnumPipe, MESSAGE);
