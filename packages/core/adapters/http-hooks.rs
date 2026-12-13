//! Application-local instrumentation; shared adapter instances do not share hooks.
use super::{HttpRequest, HttpResponse};
use std::sync::{Arc, RwLock};

pub use nest_common::interfaces::http::RequestHook;
pub type RouteTriggeredHook = Arc<dyn Fn(&str, &str) + Send + Sync>;
/// Called when the core response is committed, NOT when the socket flushes.
/// Deferred streams may still be active; this observer cannot replace the body.
pub type ResponsePreparedHook = Arc<dyn Fn(&HttpRequest, &HttpResponse) + Send + Sync>;
/// Body production is not a remote acknowledgment. A connection can fail after
/// Hyper consumes the last frame, so keep the two observations distinct.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResponseBodyOutcome {
    Consumed,
    Failed,
    Dropped,
}
#[derive(Clone, Debug)]
pub struct ResponseBodyCompletion {
    pub method: String,
    pub path: String,
    pub status: u16,
    pub bytesProduced: u64,
    pub outcome: ResponseBodyOutcome,
}
pub type ResponseBodyFinishedHook = Arc<dyn Fn(ResponseBodyCompletion) + Send + Sync>;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionOutcome {
    Closed,
    Failed(String),
    Cancelled,
}
#[derive(Clone, Debug)]
pub struct ConnectionCompletion {
    pub peer: std::net::SocketAddr,
    pub outcome: ConnectionOutcome,
}
pub type ConnectionClosedHook = Arc<dyn Fn(ConnectionCompletion) + Send + Sync>;
#[derive(Clone, Default)]
pub(crate) struct HookSnapshot {
    pub request: Option<RequestHook>,
    pub route: Option<RouteTriggeredHook>,
    pub response: Option<ResponsePreparedHook>,
    pub finish: Option<ResponsePreparedHook>,
    pub bodyFinished: Option<ResponseBodyFinishedHook>,
    pub connectionClosed: Option<ConnectionClosedHook>,
}
#[derive(Default)]
pub(crate) struct HttpHooks(RwLock<HookSnapshot>);
impl HttpHooks {
    pub fn snapshot(&self) -> HookSnapshot {
        self.0.read().unwrap().clone()
    }
    pub fn set_request(&self, hook: Option<RequestHook>) {
        let previous = std::mem::replace(&mut self.0.write().unwrap().request, hook);
        drop(previous);
    }
    pub fn set_route(&self, hook: Option<RouteTriggeredHook>) {
        let previous = std::mem::replace(&mut self.0.write().unwrap().route, hook);
        drop(previous);
    }
    pub fn set_body_finished(&self, hook: Option<ResponseBodyFinishedHook>) {
        let previous = std::mem::replace(&mut self.0.write().unwrap().bodyFinished, hook);
        drop(previous);
    }
    pub fn set_connection_closed(&self, hook: Option<ConnectionClosedHook>) {
        let previous = std::mem::replace(&mut self.0.write().unwrap().connectionClosed, hook);
        drop(previous);
    }
    pub fn set_finish(&self, hook: Option<ResponsePreparedHook>) {
        let previous = std::mem::replace(&mut self.0.write().unwrap().finish, hook);
        drop(previous);
    }
    pub fn set_response(&self, hook: Option<ResponsePreparedHook>) {
        let previous = std::mem::replace(&mut self.0.write().unwrap().response, hook);
        drop(previous);
    }
}

/// Application-local wire observations for adapter-owned listeners. This handle
/// observes the latest registration without retaining the application/adapter.
#[derive(Clone)]
pub struct HttpWireHooks(std::sync::Weak<HttpHooks>);
impl HttpWireHooks {
    pub(crate) fn new(hooks: &Arc<HttpHooks>) -> Self {
        Self(Arc::downgrade(hooks))
    }
    pub fn responseBodyFinished(&self, completion: ResponseBodyCompletion) {
        if let Some(hook) = self
            .0
            .upgrade()
            .and_then(|hooks| hooks.snapshot().bodyFinished)
        {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(completion)));
        }
    }
    pub fn connectionClosed(&self, completion: ConnectionCompletion) {
        if let Some(hook) = self
            .0
            .upgrade()
            .and_then(|hooks| hooks.snapshot().connectionClosed)
        {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(completion)));
        }
    }
}
