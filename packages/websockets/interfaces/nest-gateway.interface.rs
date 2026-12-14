use crate::{GatewayClient, WebSocketServer, gateway::HookFuture};
/// Native lifecycle contract for gateways implemented without attributes.
pub trait NestGateway: Send + Sync + 'static {
    fn afterInit(self: std::sync::Arc<Self>, _server: WebSocketServer) -> HookFuture {
        Box::pin(async { Ok(()) })
    }
    fn handleConnection(self: std::sync::Arc<Self>, _client: GatewayClient) -> HookFuture {
        Box::pin(async { Ok(()) })
    }
    fn handleDisconnect(self: std::sync::Arc<Self>, _client: GatewayClient) -> HookFuture {
        Box::pin(async { Ok(()) })
    }
}
