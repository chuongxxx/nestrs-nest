use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
/// Rust uses shared ownership so the original instance survives a failed decorator.
pub fn makeSafeInstanceDecorator<T: Send + Sync + ?Sized + 'static>(
    decorator: impl Fn(Arc<T>) -> Result<Arc<T>, String> + Send + Sync + 'static,
) -> impl Fn(Arc<T>) -> Arc<T> + Send + Sync {
    let logger = nest_common::services::Logger::new("InstrumentLogger");
    move |target| {
        let error = match catch_unwind(AssertUnwindSafe(|| decorator(target.clone()))) {
            Ok(Ok(value)) => return value,
            Ok(Err(err)) => err,
            Err(_) => "instanceDecorator panicked".to_owned(),
        };
        // A failed custom logger must not prevent the original instance from being used.
        let _ = catch_unwind(AssertUnwindSafe(|| {
            logger.warn(format!(
                "The \"instanceDecorator\" function threw an error while decorating an instance ({error}). The undecorated instance will be used instead."
            ));
        }));
        target
    }
}
