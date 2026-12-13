use crate::{DynamicModule, ForwardReference};
pub fn forwardRef(factory: impl Fn() -> DynamicModule + Send + Sync + 'static) -> DynamicModule {
    DynamicModule::Forward(forwardRefValue(factory))
}

/// Delay non-module values, including injection tokens, without evaluating the factory.
pub fn forwardRefValue<T>(factory: impl Fn() -> T + Send + Sync + 'static) -> ForwardReference<T> {
    ForwardReference::new(move || Ok(factory()))
}
