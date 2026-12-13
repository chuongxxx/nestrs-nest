use crate::{HttpError, HttpRequest, ResponseRef, interfaces::ApplicationFuture};
use std::{future::Future, pin::Pin, sync::Arc};
pub type WsHttpCallback = Arc<
    dyn Fn(
            Arc<HttpRequest>,
            ResponseRef,
        ) -> Pin<Box<dyn Future<Output = Result<(), HttpError>> + Send>>
        + Send
        + Sync,
>;
#[derive(Clone)]
pub struct WsMessageHandler<Message = String> {
    pub message: Message,
    pub callback: Arc<dyn Fn(Vec<crate::Instance>) -> crate::contracts::interceptor::InterceptorFuture + Send + Sync>,
    pub isAckHandledManually: bool,
}
pub type WsClientCallback<Client> = Arc<dyn Fn(Arc<Client>) + Send + Sync>;
pub type WsTransform = Arc<dyn Fn(crate::Instance) -> crate::NativeValueStream + Send + Sync>;

/// Socket operations are implemented by the selected platform driver.
pub trait WebSocketAdapter<Server, Client, Options>: Send + Sync {
    fn create(&self, port: u16, options: Option<Options>) -> Result<Arc<Server>, String>;
    fn bindClientConnect(&self, server: &Server, callback: WsClientCallback<Client>) -> Result<(), String>;
    fn bindClientDisconnect(&self, client: &Client, callback: WsClientCallback<Client>) -> Result<(), String>;
    fn closeClient(&self, client: &Client) -> Result<(), String>;
    fn bindMessageHandlers(&self, client: &Client, handlers: Vec<WsMessageHandler>, transform: WsTransform) -> Result<(), String>;
    fn close(&self, server: Arc<Server>) -> ApplicationFuture<'static, ()>;
}

pub trait WebSocketLifecycle<C, Config, Server>: Send + Sync {
    fn rejectClients(&self) -> Result<(), String>;
    fn register(
        &self,
        context: C,
        config: Config,
        server: Server,
    ) -> ApplicationFuture<'static, ()>;
    fn acceptClients(&self) -> Result<(), String>;
    fn close(&self) -> ApplicationFuture<'static, ()>;
}
