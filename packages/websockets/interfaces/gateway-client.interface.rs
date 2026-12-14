use super::WsResponse;
use crate::WsException;
use serde_json::Value;
use std::{future::Future, pin::Pin, sync::Arc};

type SendFuture = Pin<Box<dyn Future<Output = Result<(), WsException>> + Send>>;
type SendEvent = Arc<dyn Fn(WsResponse) -> SendFuture + Send + Sync>;

use nest_core::injector::instance_wrapper::ContextId;
use std::sync::{Mutex, OnceLock};
type ConnectionContext = OnceLock<Result<ContextId, String>>;
#[derive(Clone)]
pub struct GatewayClient {
    id: String,
    namespace: String,
    send: SendEvent,
    scope: Arc<Mutex<Option<Arc<ConnectionContext>>>>,
}
impl GatewayClient {
    pub fn new<F, Fut>(id: String, namespace: String, send: F) -> Self
    where
        F: Fn(WsResponse) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), WsException>> + Send + 'static,
    {
        Self {
            id,
            namespace,
            scope: Arc::new(Mutex::new(Some(Arc::new(OnceLock::new())))),
            send: Arc::new(move |event| Box::pin(send(event))),
        }
    }
    pub(crate) fn getContextId(
        &self,
        create: impl FnOnce(Self) -> Result<ContextId, String>,
    ) -> Result<ContextId, String> {
        let slot = self
            .scope
            .lock()
            .unwrap()
            .clone()
            .ok_or("client disconnected")?;
        slot.get_or_init(|| {
            // REQUEST must not own the context which stores its provider.
            let request = Self {
                id: self.id.clone(),
                namespace: self.namespace.clone(),
                send: self.send.clone(),
                scope: Arc::new(Mutex::new(None)),
            };
            create(request)
        })
        .clone()
    }
    pub(crate) fn releaseContext(&self) {
        let retired = self.scope.lock().unwrap().take();
        drop(retired);
    }
    pub(crate) fn connectionKey(&self) -> usize {
        Arc::as_ptr(&self.scope) as usize
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn namespace(&self) -> &str {
        &self.namespace
    }
    pub async fn emit(&self, event: impl Into<String>, data: Value) -> Result<(), WsException> {
        (self.send)(WsResponse {
            event: event.into(),
            data,
        })
        .await
    }
}
#[derive(Clone)]
pub struct GatewayContext {
    pub client: GatewayClient,
    pub event: String,
    pub ack: crate::Ack,
}
