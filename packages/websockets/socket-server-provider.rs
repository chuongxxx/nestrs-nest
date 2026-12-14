use crate::{WebSocketServer, interfaces::web_socket_server::Clients};
pub struct SocketServerProvider;
impl SocketServerProvider {
    pub(crate) fn scanForSocketServer(namespace: &str, clients: &Clients) -> WebSocketServer {
        WebSocketServer {
            namespace: namespace.into(),
            clients: std::sync::Arc::downgrade(clients),
        }
    }
}
