//! Rust-specific socket response adapter. Core still owns routing, DI and execution.
//! No HTTP parsing or framing is implemented manually; Hyper owns the wire protocol.
use super::{AbstractHttpAdapter, MemoryHttpAdapter, ResponseRef, StreamFuture};
use crate::{ContextId, injector::instance_wrapper::Instance, router::streaming_body::Readable};
use std::sync::{Arc, Mutex};

pub type DeferredState = (Readable, Option<ContextId>, Option<super::RequestLifetime>);

/// Transport-neutral single-consumer body. It owns the request context during
/// streaming, including errors/disconnect. Dropping it cancels the original source.
pub struct DeferredHttpBody {
    state: Mutex<Option<DeferredState>>,
    end: Option<crate::router::streaming_body::StreamEnd>,
}
impl DeferredHttpBody {
    pub fn new(readable: Readable) -> Self {
        Self {
            end: readable.length().is_none().then(|| readable.endHandle()),
            state: Mutex::new(Some((readable, None, None))),
        }
    }
    pub(crate) fn endWith(&self, message: &str) -> Result<(), String> {
        let mut state = self.state.lock().unwrap();
        let bytes = message.as_bytes().to_vec();
        match state.as_mut() {
            Some((body, _, _)) => body.endWith(bytes),
            None => self.end.as_ref().ok_or("cannot change committed body length")?.send(bytes),
        }
    }
    pub(crate) fn retain(&self, context: &ContextId) {
        if let Some((_, lease, _)) = self.state.lock().unwrap().as_mut() {
            *lease = Some(context.clone());
        }
    }
    pub(crate) fn retainLifetime(&self, lifetime: super::RequestLifetime) {
        if let Some((_, _, lease)) = self.state.lock().unwrap().as_mut() {
            *lease = Some(lifetime);
        }
    }
    /// The platform must hold both returned leases until the body has been
    /// sent or cancelled. Dropping either lease early ends its lifetime.
    pub fn take(&self) -> Result<DeferredState, String> {
        self.state
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| "HTTP response body already taken".into())
    }
}

/// Stateless: each application owns its listener and each response its stream.
#[derive(Default)]
pub struct HyperHttpAdapter;
impl AbstractHttpAdapter for HyperHttpAdapter {
    fn getType(&self) -> &'static str {
        "hyper"
    }
    fn mapException(&self, error: crate::HttpError) -> crate::HttpError {
        super::http_server::map_parser_exception(error)
    }
    fn supportsNetworkTransport(&self) -> bool {
        true
    }
    fn stream(&self, response: ResponseRef, body: Readable, status: Option<u16>) -> StreamFuture {
        Box::pin(async move {
            let mut res = response.lock().unwrap();
            if res.sent {
                return Err("headers already sent".into());
            }
            let code = status.or(res.status).unwrap_or(200);
            if !(100..=599).contains(&code) {
                return Err("invalid HTTP status".into());
            }
            res.status = Some(code);
            res.sent = true;
            let old = res.body.take();
            if (100..200).contains(&code) || code == 204 || code == 205 || code == 304 {
                res.ended = true;
                drop(res);
                drop(old);
                drop(body);
            } else {
                res.body = Some(Arc::new(DeferredHttpBody::new(body)));
                res.ended = false;
                drop(res);
                drop(old);
            }
            Ok(())
        })
    }
    fn reply(
        &self,
        response: &ResponseRef,
        body: Option<Instance>,
        status: Option<u16>,
    ) -> Result<(), String> {
        MemoryHttpAdapter.reply(response, body, status)
    }
    fn status(&self, response: &ResponseRef, status: u16) -> Result<(), String> {
        MemoryHttpAdapter.status(response, status)
    }
    fn end(&self, response: &ResponseRef) -> Result<(), String> {
        // If exception handling ends a not-yet-emitted deferred stream, discard it
        // outside the mutex so a user-provided cancel callback cannot re-enter it.
        let discarded = {
            let mut r = response.lock().unwrap();
            if r.body.as_ref().is_some_and(|b| b.is::<DeferredHttpBody>()) {
                r.body.take()
            } else {
                None
            }
        };
        drop(discarded);
        MemoryHttpAdapter.end(response)
    }
    fn redirect(&self, response: &ResponseRef, status: u16, url: &str) -> Result<(), String> {
        MemoryHttpAdapter.redirect(response, status, url)
    }
    fn setHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String> {
        MemoryHttpAdapter.setHeader(response, name, value)
    }
    fn appendHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String> {
        MemoryHttpAdapter.appendHeader(response, name, value)
    }
    fn isHeadersSent(&self, response: &ResponseRef) -> bool {
        MemoryHttpAdapter.isHeadersSent(response)
    }
}
