use crate::{BaseRpcExceptionFilter, RpcContext, RpcException, RpcFilter, Transport};
use std::sync::RwLock;
#[derive(Default)]
pub struct RpcExceptionsHandler(RwLock<Vec<RpcFilter>>);
impl RpcExceptionsHandler {
    pub fn setCustomFilters(&self, filters: Vec<RpcFilter>) {
        *self.0.write().unwrap() = filters;
    }
    pub async fn handle(&self, error: RpcException, ctx: &RpcContext) -> Option<serde_json::Value> {
        let filters = self.0.read().unwrap().clone();
        let error = nest_core::helpers::rethrow::invoke_callback(|| async move {
            if let Some(filter) = filters.iter().find(|f| (f.matches)(&error)) {
                (filter.handle)(error, ctx.clone()).await
            } else {
                error
            }
        })
        .await
        .unwrap_or_else(|_| RpcException::internal());
        if matches!(ctx.transport, Transport::KAFKA) && error.isRetriable() {
            return None;
        }
        Some(BaseRpcExceptionFilter::catch(error))
    }
}
