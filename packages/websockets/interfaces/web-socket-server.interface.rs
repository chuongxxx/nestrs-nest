use crate::{GatewayClient, WsException};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock, Weak},
};
pub(crate) type Clients = Arc<RwLock<BTreeMap<usize, GatewayClient>>>;
#[derive(Clone)]
pub struct WebSocketServer {
    pub namespace: String,
    pub(crate) clients: Weak<RwLock<BTreeMap<usize, GatewayClient>>>,
}
impl WebSocketServer {
    pub fn clients(&self) -> Vec<GatewayClient> {
        self.clients
            .upgrade()
            .map(|clients| clients.read().unwrap().values().cloned().collect())
            .unwrap_or_default()
    }
    pub async fn emit(&self, event: &str, data: serde_json::Value) -> Result<(), WsException> {
        let clients = self.clients();
        let mut sent = tokio::task::JoinSet::new();
        let mut first = None;
        for client in clients {
            let event = event.to_owned();
            let data = data.clone();
            sent.spawn(async move { client.emit(event, data).await });
            if sent.len() >= 32 {
                collect(&mut sent, &mut first).await
            }
        }
        while !sent.is_empty() {
            collect(&mut sent, &mut first).await
        }
        first.map_or(Ok(()), Err)
    }
}
async fn collect(
    set: &mut tokio::task::JoinSet<Result<(), WsException>>,
    error: &mut Option<WsException>,
) {
    if let Some(result) = set.join_next().await {
        if let Err(err) = result.unwrap_or_else(|_| Err(WsException::internal())) {
            error.get_or_insert(err);
        }
    }
}
