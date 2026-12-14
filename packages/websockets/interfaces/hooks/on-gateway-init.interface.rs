use crate::{WebSocketServer, gateway::HookFuture};
pub type OnGatewayInit = std::sync::Arc<dyn Fn(WebSocketServer) -> HookFuture + Send + Sync>;
