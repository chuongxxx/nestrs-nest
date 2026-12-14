use crate::{GatewayContext, GatewayHandler, GatewayReply, WsException, WsExceptionsHandler};
use nest_core::helpers::rethrow::invoke_callback;
pub struct WsProxy;
impl WsProxy {
    pub async fn create(
        handler: GatewayHandler,
        context: GatewayContext,
        data: serde_json::Value,
        filters: WsExceptionsHandler,
    ) -> Result<GatewayReply, WsException> {
        match invoke_callback(|| handler(data, context.clone()))
            .await
            .unwrap_or_else(|_| Err(WsException::internal()))
        {
            Ok(reply) => Ok(reply),
            Err(err) => invoke_callback(|| filters.handle(err, context))
                .await
                .map_err(|_| WsException::internal())?,
        }
    }
}
