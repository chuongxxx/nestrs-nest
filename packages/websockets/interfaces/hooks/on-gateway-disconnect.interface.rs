use crate::{GatewayClient, gateway::HookFuture};
pub type OnGatewayDisconnect = std::sync::Arc<dyn Fn(GatewayClient) -> HookFuture + Send + Sync>;
