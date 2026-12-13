use std::any::TypeId;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

pub const HANDLER_METADATA_SYMBOL: &str = "handler_metadata:cache";
pub trait HandlerObservableNotifier {
    type Subscription;
    fn subscribe(&self, listener: Arc<dyn Fn() + Send + Sync>) -> Self::Subscription;
}
/// A Rust class identity is TypeId, not a class name. This prevents collisions
/// between equally named types in different modules. Values are shared immutably.
pub struct HandlerMetadataStorage<TValue> {
    handlers: RwLock<HashMap<TypeId, HashMap<String, Arc<TValue>>>>,
}
impl<TValue> Default for HandlerMetadataStorage<TValue> {
    fn default() -> Self {
        Self {
            handlers: RwLock::new(HashMap::new()),
        }
    }
}
impl<TValue> HandlerMetadataStorage<TValue> {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn set(&self, controller: TypeId, methodName: impl Into<String>, metadata: TValue) {
        let previous = self
            .handlers
            .write()
            .unwrap()
            .entry(controller)
            .or_default()
            .insert(methodName.into(), Arc::new(metadata));
        drop(previous);
    }
    /// Remove metadata on dynamic controller unregistration. Existing readers
    /// retain immutable snapshots; the caller owns any destructor.
    pub fn remove(&self, controller: TypeId, method_name: &str) -> Option<Arc<TValue>> {
        let mut handlers = self.handlers.write().unwrap();
        let methods = handlers.get_mut(&controller)?;
        let removed = methods.remove(method_name);
        if methods.is_empty() {
            handlers.remove(&controller);
        }
        removed
    }
    pub fn get(&self, controller: TypeId, methodName: &str) -> Option<Arc<TValue>> {
        self.handlers
            .read()
            .unwrap()
            .get(&controller)?
            .get(methodName)
            .cloned()
    }
}
