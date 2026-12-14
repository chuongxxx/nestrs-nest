use crate::{RpcContext, RpcException};
use std::{future::Future, pin::Pin, sync::Arc};
type FilterFuture = Pin<Box<dyn Future<Output = RpcException> + Send>>;
#[derive(Clone)]
pub struct RpcFilter {
    pub(crate) matches: Arc<dyn Fn(&RpcException) -> bool + Send + Sync>,
    pub(crate) handle: Arc<dyn Fn(RpcException, RpcContext) -> FilterFuture + Send + Sync>,
}
impl RpcFilter {
    pub fn new<F, Fut>(
        matches: impl Fn(&RpcException) -> bool + Send + Sync + 'static,
        handle: F,
    ) -> Self
    where
        F: Fn(RpcException, RpcContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = RpcException> + Send + 'static,
    {
        Self {
            matches: Arc::new(matches),
            handle: Arc::new(move |e, c| Box::pin(handle(e, c))),
        }
    }
}
