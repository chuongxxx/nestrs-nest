use super::{ValidationError, ValidatorOptions};

/// Async validators own their inputs so drivers may await I/O without
/// borrowing the request or holding a registry lock.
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
