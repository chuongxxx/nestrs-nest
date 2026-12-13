use crate::{
    Gateway, GatewayClient, GatewayContext, GatewayHandler, GatewayHook, GatewayReply, WsException,
};
use nest_core::helpers::rethrow::invoke_callback;
use serde_json::Value;
use std::{collections::BTreeMap, sync::RwLock};

#[derive(Default, Clone)]
struct Namespace {
    messages: BTreeMap<String, GatewayHandler>,
    connection: Vec<GatewayHook>,
    disconnect: Vec<GatewayHook>,
}
#[derive(Default)]
pub struct WebSocketsController {
    namespaces: RwLock<BTreeMap<String, Namespace>>,
}
impl WebSocketsController {
    pub fn discover(&self, app: &nest_core::NestApplicationContext) -> Result<(), String> {
        let gateways = crate::GatewayMetadataExplorer::explore(app)?;
        let mut current = self.namespaces.write().unwrap();
        let mut next = current.clone();
        for gateway in gateways {
            Self::merge(&mut next, gateway)?;
        }
        *current = next;
        Ok(())
    }
    pub fn registerGateway(&self, gateway: Gateway) -> Result<(), String> {
        Self::merge(&mut self.namespaces.write().unwrap(), gateway)
    }
    fn merge(namespaces: &mut BTreeMap<String, Namespace>, gateway: Gateway) -> Result<(), String> {
        if !gateway.namespace.starts_with('/') {
            return Err("gateway namespace must start with /".into());
        }
        let namespace = namespaces.entry(gateway.namespace.clone()).or_default();
        if let Some(duplicate) = gateway
            .handlers
            .keys()
            .find(|event| namespace.messages.contains_key(*event))
        {
            return Err(format!(
                "duplicate WebSocket handler {} for {duplicate}",
                gateway.namespace
            ));
        }
        namespace.messages.extend(gateway.handlers);
        namespace.connection.extend(gateway.connection);
        namespace.disconnect.extend(gateway.disconnect);
        Ok(())
    }
    pub fn getNamespaces(&self) -> Vec<String> {
        self.namespaces.read().unwrap().keys().cloned().collect()
    }
    pub fn hasHandler(&self, namespace: &str, event: &str) -> bool {
        self.namespaces
            .read()
            .unwrap()
            .get(namespace)
            .is_some_and(|n| n.messages.contains_key(event))
    }
    pub fn getEvents(&self, namespace: &str) -> Vec<String> {
        self.namespaces
            .read()
            .unwrap()
            .get(namespace)
            .map(|entry| entry.messages.keys().cloned().collect())
            .unwrap_or_default()
    }
    pub async fn handleConnection(&self, client: GatewayClient) -> Result<(), WsException> {
        let hooks = self
            .namespaces
            .read()
            .unwrap()
            .get(client.namespace())
            .map(|entry| entry.connection.clone())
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
            .namespaces
            .read()
            .unwrap()
            .get(client.namespace())
            .map(|entry| entry.disconnect.clone())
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
        let handler = self
            .namespaces
            .read()
            .unwrap()
            .get(client.namespace())
            .and_then(|entry| entry.messages.get(event))
            .cloned();
        let handler =
            handler.ok_or_else(|| WsException::new("No matching WebSocket message handler"))?;
        invoke_callback(|| {
            handler(
                data,
                GatewayContext {
                    client,
                    event: event.into(),
                },
            )
        })
        .await
        .map_err(|_| WsException::internal())?
    }
}
