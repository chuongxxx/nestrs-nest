/// Explicit metadata replaces TS Reflect. Scope order is global, class, method.
pub trait ContextCreator<T: Clone> {
    fn createConcreteContext(&self, metadata: &[T]) -> Vec<T> {
        metadata.to_vec()
    }
    fn getGlobalMetadata<'a>(&self, global: &'a [T]) -> &'a [T] { global }
    fn reflectClassMetadata<'a>(&self, class: &'a [T]) -> &'a [T] { class }
    fn reflectMethodMetadata<'a>(&self, method: &'a [T]) -> &'a [T] { method }
    fn pickEnhancer(&self, instance: Option<T>, static_binding: Option<T>) -> Option<T> {
        instance.or(static_binding)
    }
    fn createContext(&self, global: &[T], class: &[T], method: &[T]) -> Vec<T> {
        let mut result = self.createConcreteContext(self.getGlobalMetadata(global));
        result.extend(self.createConcreteContext(self.reflectClassMetadata(class)));
        result.extend(self.createConcreteContext(self.reflectMethodMetadata(method)));
        result
    }
}

use crate::{
    ApplicationConfig,
    constants::EnhancerSubtype,
    injector::{
        constants::STATIC_CONTEXT,
        instance_wrapper::{ContextId, Instance},
    },
};

/// Share the global pipeline across HTTP and external transports. Resolve
/// scoped entries for a request or explicit inquirer, after the application-wide entries.
pub(crate) async fn resolveGlobalMetadata<T: Clone + Send + Sync + 'static>(
    config: &ApplicationConfig,
    context: &ContextId,
    hasInquirer: bool,
    kind: EnhancerSubtype,
    mut values: Vec<Instance>,
) -> Result<Vec<T>, String> {
    if hasInquirer || context != &*STATIC_CONTEXT {
        for binding in config.getScopedApplicationEnhancers(kind) {
            values.push(binding.resolve(context).await?);
        }
    }
    values
        .into_iter()
        .map(|value| {
            value
                .downcast_ref::<T>()
                .cloned()
                .ok_or_else(|| "global enhancer type mismatch".to_owned())
        })
        .collect()
}
