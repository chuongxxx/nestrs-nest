use crate::InjectionToken;
use serde_json::{Map, Value};

/// Native class composition. Values belong to the configured type and each
/// call delegates construction to the original factory with its own arguments.
pub struct ConfiguredClass<F> {
    pub token: InjectionToken,
    values: std::sync::Arc<Map<String, Value>>,
    constructor: F,
}

pub struct ConfiguredInstance<T> {
    pub base: T,
    pub values: std::sync::Arc<Map<String, Value>>,
}

impl<T> std::ops::Deref for ConfiguredInstance<T> {
    type Target = T;
    fn deref(&self) -> &T { &self.base }
}

impl<F> ConfiguredClass<F> {
    pub fn construct<A, T>(&self, args: A) -> ConfiguredInstance<T>
    where F: Fn(A) -> T {
        ConfiguredInstance { base: (self.constructor)(args), values: self.values.clone() }
    }
}

pub fn MergeWithValues<F>(values: Map<String, Value>, name: &str, constructor: F) -> ConfiguredClass<F> {
    let token = InjectionToken::named(format!("{name}{}", Value::Object(values.clone())));
    ConfiguredClass { token, values: std::sync::Arc::new(values), constructor }
}
