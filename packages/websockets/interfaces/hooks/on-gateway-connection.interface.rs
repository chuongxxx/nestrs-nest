use crate::{GatewayClient, gateway::HookFuture};
pub type OnGatewayConnection = std::sync::Arc<dyn Fn(GatewayClient) -> HookFuture + Send + Sync>;
