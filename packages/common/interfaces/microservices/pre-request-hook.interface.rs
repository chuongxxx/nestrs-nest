use crate::contracts::{
    execution_context_host::ExecutionContextHost, http_error::HttpError, instance::Instance,
};
use std::{future::Future, pin::Pin, sync::Arc};
pub type HookFuture = Pin<Box<dyn Future<Output = Result<Instance, HttpError>> + Send>>;
pub type Next = Arc<dyn Fn() -> HookFuture + Send + Sync>;
/// The continuation enters the guard / interceptor / pipe chain in this task's scope.
pub type PreRequestHook = Arc<dyn Fn(ExecutionContextHost, Next) -> HookFuture + Send + Sync>;
