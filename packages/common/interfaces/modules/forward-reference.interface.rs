use super::DynamicModule;
use std::sync::Arc;

pub struct ForwardReference<T = DynamicModule>(Arc<dyn Fn() -> Result<T, String> + Send + Sync>);
impl<T> Clone for ForwardReference<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<T> ForwardReference<T> {
    pub fn new(factory: impl Fn() -> Result<T, String> + Send + Sync + 'static) -> Self {
        Self(Arc::new(factory))
    }
    pub fn resolve(&self) -> Result<T, String> {
        (self.0)()
    }
}
