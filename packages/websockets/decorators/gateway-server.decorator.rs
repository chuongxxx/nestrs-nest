use crate::WebSocketServer;
#[derive(Default)]
pub struct GatewayServer(std::sync::RwLock<Option<WebSocketServer>>);
impl GatewayServer {
    pub fn assign(&self, server: WebSocketServer) {
        *self.0.write().unwrap() = Some(server);
    }
    pub fn get(&self) -> Option<WebSocketServer> {
        self.0.read().unwrap().clone()
    }
}
