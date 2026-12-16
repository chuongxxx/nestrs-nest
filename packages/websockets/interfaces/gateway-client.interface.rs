use super::WsResponse;
use crate::WsException;
use serde_json::Value;
use std::{any::Any, future::Future, pin::Pin, sync::Arc};

type SendFuture = Pin<Box<dyn Future<Output = Result<(), WsException>> + Send>>;
type SendEvent = Arc<dyn Fn(WsResponse) -> SendFuture + Send + Sync>;
type RoomHandler = Arc<dyn Fn(GatewayRoomAction) -> SendFuture + Send + Sync>;

/// Transport operations performed on server-selected room names.
#[derive(Clone)]
pub enum GatewayRoomAction {
    Join(String),
    Leave(String),
    Emit(String, WsResponse),
}

use nest_core::injector::instance_wrapper::ContextId;
use std::sync::{Mutex, OnceLock};
type ConnectionContext = OnceLock<Result<ContextId, String>>;
#[derive(Clone)]
pub struct GatewayClient {
    id: String,
    namespace: String,
    send: SendEvent,
    scope: Arc<Mutex<Option<Arc<ConnectionContext>>>>,
    principal: Option<Arc<dyn Any + Send + Sync>>,
    room_handler: Option<RoomHandler>,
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
            principal: None,
            room_handler: None,
        }
    }
    /// Set by the trusted transport after its verifier accepts a connection.
    pub fn withVerifiedPrincipal(mut self, principal: Arc<dyn Any + Send + Sync>) -> Self {
        self.principal = Some(principal);
        self
    }
    /// A server-verified principal. This value is never deserialized from a message.
    pub fn verifiedPrincipal<P: Any + Send + Sync>(&self) -> Option<Arc<P>> {
        self.principal.as_ref()?.clone().downcast::<P>().ok()
    }

    pub fn withRoomHandler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(GatewayRoomAction) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), WsException>> + Send + 'static,
    {
        self.room_handler = Some(Arc::new(move |action| Box::pin(handler(action))));
        self
    }
    /// Join a room chosen by server-side authorization, not an unchecked client input.
    pub async fn joinRoom(&self, room: impl Into<String>) -> Result<(), WsException> {
        self.roomAction(GatewayRoomAction::Join(room.into())).await
    }
    pub async fn leaveRoom(&self, room: impl Into<String>) -> Result<(), WsException> {
        self.roomAction(GatewayRoomAction::Leave(room.into())).await
    }
    /// Emit to all sockets in a server-selected room in this namespace, including this socket
    /// if it is still a member. The namespace remains reachable while the adapter is running.
    pub async fn emitToRoom(
        &self,
        room: impl Into<String>,
        event: impl Into<String>,
        data: Value,
    ) -> Result<(), WsException> {
        self.roomAction(GatewayRoomAction::Emit(
            room.into(),
            WsResponse {
                event: event.into(),
                data,
            },
        ))
        .await
    }
    async fn roomAction(&self, action: GatewayRoomAction) -> Result<(), WsException> {
        self.room_handler
            .as_ref()
            .ok_or_else(|| WsException::new("WebSocket rooms are not supported by this adapter"))?(
            action,
        )
        .await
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
                principal: self.principal.clone(),
                room_handler: self.room_handler.clone(),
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
