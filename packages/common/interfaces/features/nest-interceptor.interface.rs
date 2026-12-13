pub use crate::contracts::{
    enhancers::InterceptorClass,
    interceptor::{CallHandler, InterceptorFuture, NestInterceptor},
};

/// Keep the Nest next.handle() spelling while retaining callable handlers.
pub trait CallHandlerExt {
    fn handle(&self) -> InterceptorFuture;
}
impl CallHandlerExt for CallHandler {
    fn handle(&self) -> InterceptorFuture {
        self()
    }
}
