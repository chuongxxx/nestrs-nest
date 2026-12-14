use crate::{GatewayClient, GatewayContext};
pub fn ConnectedSocket(context: &GatewayContext) -> GatewayClient {
    context.client.clone()
}
