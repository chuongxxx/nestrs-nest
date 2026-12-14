use crate::{GatewayClient, WebSocketsController, WsException};
use std::sync::Arc;
pub trait AbstractWsAdapter: nest_core::NativeWebSocketAdapter {
    fn controller(&self) -> &Arc<WebSocketsController>;
    fn bindClientConnect(
        &self,
        client: GatewayClient,
    ) -> impl std::future::Future<Output = Result<(), WsException>> + Send {
        self.controller().handleConnection(client)
    }
    fn bindClientDisconnect(
        &self,
        client: GatewayClient,
    ) -> impl std::future::Future<Output = ()> + Send {
        self.controller().handleDisconnect(client)
    }
}
