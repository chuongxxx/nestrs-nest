use crate::{ClientsContainer, ListenersController, Server, Transport};
use nest_core::NestApplicationContext;
use std::sync::Arc;
#[derive(Default)]
pub struct MicroservicesModule {
    pub clients: ClientsContainer,
}
impl MicroservicesModule {
    pub fn setupListeners(
        app: &NestApplicationContext,
        server: &Arc<Server>,
        transport: Transport,
    ) -> Result<Arc<Server>, String> {
        ListenersController::registerPatternHandlers(app, server, transport)
    }
    pub async fn close(&self) -> Result<(), crate::RpcException> {
        self.clients.close().await
    }
}
