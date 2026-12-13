use super::ClassTransformOptions;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

/// A DTO or Vec<DTO> determines the result shape at the call site.
pub trait TransformerPackage<T>: Send + Sync {
    fn plainToInstance(&self, input: Value, options: &ClassTransformOptions) -> Result<T, String>;
    fn classToPlain(&self, object: &T, options: &ClassTransformOptions) -> Result<Value, String>;
}

pub(crate) fn applyExclusions(value: &mut Value, options: &ClassTransformOptions) {
    if options.excludePrefixes.is_empty() {
        return;
    }
    let mut pending = vec![value];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(fields) => {
                fields.retain(|key, _| {
                    !options
                        .excludePrefixes
                        .iter()
                        .any(|prefix| key.starts_with(prefix))
                });
                pending.extend(fields.values_mut());
            }
            Value::Array(items) => pending.extend(items.iter_mut()),
            _ => {}
        }
    }
}

pub struct SerdeTransformer;
impl<T: DeserializeOwned + Serialize> TransformerPackage<T> for SerdeTransformer {
    fn plainToInstance(
        &self,
        mut input: Value,
        options: &ClassTransformOptions,
    ) -> Result<T, String> {
        applyExclusions(&mut input, options);
        serde_json::from_value(input).map_err(|error| error.to_string())
    }
    fn classToPlain(&self, object: &T, options: &ClassTransformOptions) -> Result<Value, String> {
        let mut value = serde_json::to_value(object).map_err(|error| error.to_string())?;
        applyExclusions(&mut value, options);
        Ok(value)
    }
}
