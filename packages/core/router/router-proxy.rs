use crate::{
    adapters::{HttpRequest, ResponseRef},
    exceptions::{base_exception_filter::HttpError, exceptions_handler::ExceptionsHandler},
};
use std::{future::Future, pin::Pin, sync::Arc};
pub type RouterProxyFuture = Pin<Box<dyn Future<Output = Result<(), HttpError>> + Send>>;
pub type RouterProxyCallback =
    Arc<dyn Fn(Arc<HttpRequest>, ResponseRef) -> RouterProxyFuture + Send + Sync>;
pub type RouterExceptionCallback =
    Arc<dyn Fn(HttpError, Arc<HttpRequest>, ResponseRef) -> RouterProxyFuture + Send + Sync>;
pub type ProxiedCallback = Arc<
    dyn Fn(
            Arc<HttpRequest>,
            ResponseRef,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;
pub type ProxiedExceptionCallback = Arc<
    dyn Fn(
            HttpError,
            Arc<HttpRequest>,
            ResponseRef,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;
pub struct RouterProxy;
impl RouterProxy {
    pub fn createProxy(
        &self,
        target: RouterProxyCallback,
        handler: Arc<ExceptionsHandler>,
    ) -> ProxiedCallback {
        let proxy =
            self.createProxyWithNext(Arc::new(move |req, res, _| target(req, res)), handler);
        Arc::new(move |req, res| proxy(req, res, Arc::new(|| {})))
    }
    pub fn createExceptionLayerProxy(
        &self,
        target: RouterExceptionCallback,
        handler: Arc<ExceptionsHandler>,
    ) -> ProxiedExceptionCallback {
        let proxy = self.createExceptionLayerProxyWithNext(
            Arc::new(move |error, req, res, _| target(error, req, res)),
            handler,
        );
        Arc::new(move |error, req, res| proxy(error, req, res, Arc::new(|| {})))
    }
}

use super::route_params_factory::NextCallback;
pub type ProxyResult = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;
pub type RouterNextCallback =
    Arc<dyn Fn(Arc<HttpRequest>, ResponseRef, NextCallback) -> RouterProxyFuture + Send + Sync>;
pub type ExceptionNextCallback = Arc<
    dyn Fn(HttpError, Arc<HttpRequest>, ResponseRef, NextCallback) -> RouterProxyFuture
        + Send
        + Sync,
>;
impl RouterProxy {
    pub fn createProxyWithNext(
        &self,
        target: RouterNextCallback,
        handler: Arc<ExceptionsHandler>,
    ) -> impl Fn(Arc<HttpRequest>, ResponseRef, NextCallback) -> ProxyResult + Send + Sync + 'static
    {
        move |req, res, next| {
            let (target, handler) = (target.clone(), handler.clone());
            Box::pin(async move {
                match crate::helpers::rethrow::invoke_callback(|| {
                    target(req.clone(), res.clone(), next)
                })
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(error)) => handler.next(error, req, res).await,
                    Err(error) => handler.next(HttpError::Unknown(error), req, res).await,
                }
            })
        }
    }
    pub fn createExceptionLayerProxyWithNext(
        &self,
        target: ExceptionNextCallback,
        handler: Arc<ExceptionsHandler>,
    ) -> impl Fn(HttpError, Arc<HttpRequest>, ResponseRef, NextCallback) -> ProxyResult
    + Send
    + Sync
    + 'static {
        move |error, req, res, next| {
            let (target, handler) = (target.clone(), handler.clone());
            Box::pin(async move {
                match crate::helpers::rethrow::invoke_callback(|| {
                    target(error, req.clone(), res.clone(), next)
                })
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(error)) => handler.next(error, req, res).await,
                    Err(error) => handler.next(HttpError::Unknown(error), req, res).await,
                }
            })
        }
    }
}
