use super::native_pipe::{NativePipe, TransformFuture, native_pipe};
use crate::{HttpValue, Instance, contracts::pipe::PipeArgumentMetadata};
use std::sync::Arc;

#[derive(Clone)]
pub struct DefaultValuePipe {
    defaultValue: Arc<dyn Fn() -> Instance + Send + Sync>,
}
impl Default for DefaultValuePipe {
    fn default() -> Self {
        Self::new(HttpValue::Null)
    }
}
impl DefaultValuePipe {
    pub fn new<T: Clone + Send + Sync + 'static>(defaultValue: T) -> Self {
        Self::withFactory(move || defaultValue.clone())
    }
    pub fn withFactory<T: Send + Sync + 'static>(
        factory: impl Fn() -> T + Send + Sync + 'static,
    ) -> Self {
        Self {
            defaultValue: Arc::new(move || Arc::new(factory())),
        }
    }
    pub fn transform(&self, value: Instance) -> Instance {
        let missing = value.is::<()>()
            || value
                .downcast_ref::<f32>()
                .is_some_and(|number| number.is_nan())
            || value
                .downcast_ref::<serde_json::Value>()
                .is_some_and(serde_json::Value::is_null)
            || value
                .downcast_ref::<f64>()
                .is_some_and(|number| number.is_nan())
            || value.downcast_ref::<HttpValue>().is_some_and(|input| {
                matches!(input, HttpValue::Null)
                    || matches!(input, HttpValue::Number(number) if number.is_nan())
            });
        if missing {
            (self.defaultValue)()
        } else {
            value
        }
    }
    pub fn copyDefaultValue(value: &Instance) -> Instance {
        if let Some(v @ (HttpValue::Object(_) | HttpValue::Array(_))) =
            value.downcast_ref::<HttpValue>()
        {
            return Arc::new(v.clone());
        }
        if let Some(v) = value.downcast_ref::<serde_json::Value>()
            && (v.is_object() || v.is_array())
        {
            return Arc::new(v.clone());
        }
        value.clone()
    }
}
impl NativePipe for DefaultValuePipe {
    fn run(self: Arc<Self>, value: Instance, _: PipeArgumentMetadata) -> TransformFuture {
        Box::pin(async move { Ok(self.transform(value)) })
    }
}
native_pipe!(DefaultValuePipe);
