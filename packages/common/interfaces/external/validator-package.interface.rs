use super::{ValidationError, ValidatorOptions};

/// Async validators own their inputs so drivers may await I/O without
/// borrowing the request or holding a registry lock. Like a synchronous
/// validator package, the implementation applies options per property.
pub trait AsyncValidatorPackage<T>: Send + Sync {
    fn validate(&self, object: std::sync::Arc<T>, options: ValidatorOptions)
        -> impl std::future::Future<Output = Vec<ValidationError>> + Send;
}

impl<T, F, Fut> AsyncValidatorPackage<T> for F
where
    F: Fn(std::sync::Arc<T>, ValidatorOptions) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Vec<ValidationError>> + Send,
{
    fn validate(&self, object: std::sync::Arc<T>, options: ValidatorOptions)
        -> impl std::future::Future<Output = Vec<ValidationError>> + Send {
        self(object, options)
    }
}

/// Applies validation rules and options to the object. In particular,
/// `stopAtFirstError` suppresses later constraints on each property, not
/// errors from later properties. The framework preserves the returned tree.
pub trait ValidatorPackage<T>: Send + Sync {
    fn validate(&self, object: &T, options: &ValidatorOptions) -> Vec<ValidationError>;
}

impl<T, F> ValidatorPackage<T> for F
where
    F: Fn(&T, &ValidatorOptions) -> Vec<ValidationError> + Send + Sync,
{
    fn validate(&self, object: &T, options: &ValidatorOptions) -> Vec<ValidationError> {
        self(object, options)
    }
}
