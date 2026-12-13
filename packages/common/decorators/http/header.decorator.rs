use std::sync::Arc;

#[derive(Clone)]
pub struct CustomHeader {
    pub name: String,
    pub value: Arc<dyn Fn() -> String + Send + Sync>,
}

/// Resolve the callback for each response, never during module registration.
pub fn Header(name: impl Into<String>, value: impl Fn() -> String + Send + Sync + 'static) -> CustomHeader {
    CustomHeader { name: name.into(), value: Arc::new(value) }
}
