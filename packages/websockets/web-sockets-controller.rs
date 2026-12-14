use crate::{Gateway, GatewayClient, GatewayContext, GatewayReply, WsException};
use nest_core::helpers::rethrow::invoke_callback;
use serde_json::Value;
use std::sync::RwLock;

#[derive(Default)]
pub struct WebSocketsController {
    host: std::sync::OnceLock<String>,
    sockets: crate::sockets_container::SocketsContainer,
    filters: RwLock<crate::WsExceptionsHandler>,
}
impl WebSocketsController {
    pub fn discover(&self, app: &nest_core::NestApplicationContext) -> Result<(), String> {
        self.sockets
            .bind(crate::GatewayMetadataExplorer::explore(app)?)
    }
    pub fn registerGateway(&self, gateway: Gateway) -> Result<(), String> {
        self.sockets.register(gateway)
    }
    pub fn getNamespaces(&self) -> Vec<String> {
        self.sockets
            .active
            .read()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }
    pub fn hasHandler(&self, namespace: &str, event: &str) -> bool {
        self.sockets
            .active
            .read()
            .unwrap()
            .get(namespace)
            .is_some_and(|n| n.messages.contains_key(event))
    }
    pub fn getEvents(&self, namespace: &str) -> Vec<String> {
        self.sockets
            .active
            .read()
            .unwrap()
            .get(namespace)
            .map(|entry| entry.messages.keys().cloned().collect())
            .unwrap_or_default()
    }
    pub fn server(&self, namespace: &str) -> Option<crate::WebSocketServer> {
        self.sockets
            .active
            .read()
            .unwrap()
            .get(namespace)
            .map(|entry| {
                crate::socket_server_provider::SocketServerProvider::scanForSocketServer(
                    namespace,
                    &entry.clients,
                )
            })
    }
    pub async fn afterInit(&self) -> Result<(), String> {
        let pending: Vec<_> = self
            .sockets
            .active
            .read()
            .unwrap()
            .iter()
            .map(|(name, entry)| {
                (
                    crate::socket_server_provider::SocketServerProvider::scanForSocketServer(
                        name,
                        &entry.clients,
                    ),
                    entry.init.clone(),
                )
            })
            .collect();
        for (server, hooks) in pending {
            for hook in hooks {
                invoke_callback(|| hook(server.clone()))
                    .await?
                    .map_err(|err| err.to_string())?;
            }
        }
        Ok(())
    }
    pub async fn handleConnection(&self, client: GatewayClient) -> Result<(), WsException> {
        let hooks = self
            .sockets
            .active
            .read()
            .unwrap()
            .get(client.namespace())
            .map(|entry| {
                if entry
                    .clients
                    .write()
                    .unwrap()
                    .insert(client.connectionKey(), client.clone())
                    .is_some()
                {
                    return vec![];
                }
                entry.connection.clone()
            })
            .unwrap_or_default();
        for hook in hooks {
            invoke_callback(|| hook(client.clone()))
                .await
                .map_err(|_| WsException::internal())??;
        }
        Ok(())
    }
    pub async fn handleDisconnect(&self, client: GatewayClient) {
        let hooks = self
            .sockets
            .active
            .read()
            .unwrap()
            .get(client.namespace())
            .map(|entry| {
                if entry
                    .clients
                    .write()
                    .unwrap()
                    .remove(&client.connectionKey())
                    .is_none()
                {
                    return vec![];
                }
                entry.disconnect.clone()
            })
            .unwrap_or_default();
        struct Cleanup(GatewayClient);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                self.0.releaseContext()
            }
        }
        let _cleanup = Cleanup(client.clone());
        for hook in hooks {
            let _ = invoke_callback(|| hook(client.clone())).await;
        }
    }
    pub async fn handleMessage(
        &self,
        event: &str,
        data: Value,
        client: GatewayClient,
    ) -> Result<GatewayReply, WsException> {
        self.handleMessageWithAck(event, data, client, crate::Ack::default())
            .await
    }
    pub async fn handleMessageWithAck(
        &self,
        event: &str,
        data: Value,
        client: GatewayClient,
        ack: crate::Ack,
    ) -> Result<GatewayReply, WsException> {
        let handler = self
            .sockets
            .active
            .read()
            .unwrap()
            .get(client.namespace())
            .and_then(|entry| entry.messages.get(event))
            .cloned();
        let handler =
            handler.ok_or_else(|| WsException::new("No matching WebSocket message handler"))?;
        let filters = self.filters.read().unwrap().clone();
        crate::ws_proxy::WsProxy::create(
            handler,
            GatewayContext {
                client,
                event: event.into(),
                ack,
            },
            data,
            filters,
        )
        .await
    }
    pub fn setCustomFilters(&self, filters: Vec<crate::WsFilter>) {
        self.filters.write().unwrap().setCustomFilters(filters);
    }
}

impl WebSocketsController {
    pub fn listenerHost(&self) -> Option<&str> {
        self.host.get().map(String::as_str)
    }
    pub fn discoverListeners(
        &self,
        app: &nest_core::NestApplicationContext,
    ) -> Result<std::collections::BTreeMap<u16, std::sync::Arc<Self>>, String> {
        let mut children = std::collections::BTreeMap::<u16, std::sync::Arc<Self>>::new();
        let mut shared = Vec::new();
        let mut gateways = crate::GatewayMetadataExplorer::explore(app)?;
        gateways.extend(self.sockets.dedicated.read().unwrap().iter().cloned());
        for mut gateway in gateways {
            if gateway.port == 0 {
                shared.push(gateway);
                continue;
            }
            let shared_port = children.contains_key(&gateway.port);
            let child = children.entry(gateway.port).or_insert_with(|| {
                std::sync::Arc::new(Self {
                    filters: RwLock::new(self.filters.read().unwrap().clone()),
                    ..Default::default()
                })
            });
            if let Some(host) = gateway.host.take() {
                if host.is_empty()
                    || (shared_port && child.host.get().is_none())
                    || child.host.get_or_init(|| host.clone()) != &host
                {
                    return Err(format!(
                        "Incompatible host {host} for gateway port {}",
                        gateway.port
                    ));
                }
            }
            gateway.port = 0;
            child.registerGateway(gateway)?;
        }
        self.sockets.bind(shared)?;
        Ok(children)
    }
}
