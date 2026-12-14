use crate::{GatewayContext, WsException, gateway::HookFuture};
use std::sync::Arc;
#[derive(Clone)]
pub struct WsFilter {
    pub matches: Arc<dyn Fn(&WsException) -> bool + Send + Sync>,
    pub catch: Arc<dyn Fn(WsException, GatewayContext) -> HookFuture + Send + Sync>,
}
impl WsFilter {
    pub fn new<F, Fut>(
        matches: impl Fn(&WsException) -> bool + Send + Sync + 'static,
        catch: F,
    ) -> Self
    where
        F: Fn(WsException, GatewayContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), WsException>> + Send + 'static,
    {
        Self {
            matches: Arc::new(matches),
            catch: Arc::new(move |error, ctx| Box::pin(catch(error, ctx))),
        }
    }
}
