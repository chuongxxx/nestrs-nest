use crate::Client;
#[derive(Default)]
pub struct ClientsContainer(std::sync::Mutex<Vec<Client>>);
impl ClientsContainer {
    pub fn getAllClients(&self) -> Vec<Client> {
        self.0.lock().unwrap().clone()
    }
    pub fn addClient(&self, client: Client) {
        self.0.lock().unwrap().push(client)
    }
    pub fn clear(&self) {
        let old = std::mem::take(&mut *self.0.lock().unwrap());
        drop(old)
    }
    pub async fn close(&self) -> Result<(), crate::RpcException> {
        let clients = std::mem::take(&mut *self.0.lock().unwrap());
        let mut pending = tokio::task::JoinSet::new();
        for c in clients {
            pending.spawn(async move { c.close().await });
        }
        let mut result = Ok(());
        while let Some(next) = pending.join_next().await {
            result = result.and(next.unwrap_or_else(|_| Err(crate::RpcException::internal())))
        }
        result
    }
}
