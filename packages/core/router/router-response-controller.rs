use crate::{
    adapters::{AbstractHttpAdapter, ResponseRef},
    injector::instance_wrapper::Instance,
};
use std::{future::Future, pin::Pin, sync::Arc};
/// Application-owned template engine adapter. Engine receives a declared template
/// name and the typed handler result; it owns template lookup, escaping and rendering.
pub type ViewRenderer = Arc<
    dyn Fn(String, Instance) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send>>
        + Send
        + Sync,
>;
pub use nest_common::contracts::native_response::RedirectResponse;
pub use nest_common::decorators::http::CustomHeader;
/// Disjoint input kinds preserve the output type of ordinary futures while
/// letting direct handler streams resolve to their final emission.
pub enum DeferredResult {}
pub enum HandlerResult {}
pub trait ResponseInput<Kind> {
    type Output;
    fn resolve(self) -> impl Future<Output = Self::Output>;
}
impl<F: Future> ResponseInput<DeferredResult> for F {
    type Output = F::Output;
    fn resolve(self) -> impl Future<Output = Self::Output> {
        self
    }
}
async fn resolve_handler_result(result: Instance) -> Result<Instance, String> {
    match result.downcast_ref::<crate::NativeResultStream>() {
        Some(stream) => stream.lastValue().await,
        None => Ok(result),
    }
}
impl ResponseInput<HandlerResult> for Instance {
    type Output = Result<Instance, String>;
    async fn resolve(self) -> Self::Output {
        resolve_handler_result(self).await
    }
}
impl ResponseInput<HandlerResult> for crate::NativeResultStream {
    type Output = Result<Instance, String>;
    async fn resolve(self) -> Self::Output {
        self.lastValue().await
    }
}

pub struct RouterResponseController {
    applicationRef: Arc<dyn AbstractHttpAdapter>,
}
impl RouterResponseController {
    pub fn new(applicationRef: Arc<dyn AbstractHttpAdapter>) -> Self {
        Self { applicationRef }
    }
    pub async fn apply(
        &self,
        result: Option<Instance>,
        response: &ResponseRef,
        httpStatusCode: Option<u16>,
    ) -> Result<(), String> {
        self.applicationRef.reply(response, result, httpStatusCode)
    }
    pub async fn render(
        &self,
        renderer: ViewRenderer,
        template: &str,
        model: Instance,
        response: &ResponseRef,
        status: u16,
    ) -> Result<(), String> {
        if template.trim().is_empty() {
            return Err("empty view template".into());
        }
        let model = self.resolveResult(model).await?;
        if crate::router::streaming_body::isStreamingBody(&model) {
            crate::helpers::destroy_unsent_body::destroyUnsentBody(&model).await;
            return Err("streaming response cannot be rendered as a view model".into());
        }
        let html =
            crate::helpers::rethrow::invoke_callback(|| renderer(template.to_owned(), model))
                .await??;
        if self
            .applicationRef
            .getHeader(response, "content-type")
            .is_none()
        {
            self.applicationRef
                .setHeader(response, "content-type", "text/html; charset=utf-8")?;
        }
        self.applicationRef.reply(
            response,
            Some(Arc::new(crate::adapters::HttpValue::String(html))),
            Some(status),
        )
    }
    pub async fn stream(
        &self,
        value: Instance,
        response: &ResponseRef,
        request: &crate::adapters::HttpRequest,
        status: Option<u16>,
    ) -> Result<(), String> {
        use crate::router::streaming_body::*;
        let web = value.downcast_ref::<WebResponse>();
        let body = getSource(&value);
        let status = web.map(|w| w.status).or(status);
        let headers = || -> Result<(), String> {
            if let Some(web) = web {
                for (name, values) in getWebResponseHeaders(web) {
                    for (i, value) in values.iter().enumerate() {
                        if i == 0 {
                            self.applicationRef.setHeader(response, &name, value)?
                        } else {
                            self.applicationRef.appendHeader(response, &name, value)?
                        }
                    }
                }
                for (_, values) in web
                    .headers
                    .iter()
                    .filter(|(n, _)| n.eq_ignore_ascii_case("set-cookie"))
                {
                    for cookie in values {
                        self.applicationRef
                            .appendHeader(response, "set-cookie", cookie)?
                    }
                }
            }
            if web.is_none()
                && let Some(body) = body
            {
                for (name, values) in body.headers() {
                    if self.applicationRef.getHeader(response, name).is_none() {
                        for (index, value) in values.iter().enumerate() {
                            if index == 0 {
                                self.applicationRef.setHeader(response, name, value)?;
                            } else {
                                self.applicationRef.appendHeader(response, name, value)?;
                            }
                        }
                    }
                }
            }
            Ok(())
        };
        let Some(body) = body else {
            headers()?;
            return self.applicationRef.reply(response, None, status);
        };
        if isStreamingBodyConsumed(body) {
            return Err("body has already been consumed".into());
        }
        if request.method == "HEAD"
            || status.is_some_and(|s| (100..200).contains(&s) || s == 204 || s == 205 || s == 304)
        {
            cancelStreamingBody(body).await;
            headers()?;
            return self.applicationRef.reply(response, None, status);
        }
        let mut iterator = openStreamingBody(body)?;
        let cancellation = requestClose(request);
        let first = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(()),
            first = iterator.next() => first,
        };
        let first = match first {
            Ok(first) => first,
            Err(error) => match body.errorHandler() {
                Some(handler) => {
                    return handler(
                        &error,
                        response,
                        &crate::adapters::HttpServerRef(self.applicationRef.as_ref()),
                    );
                }
                None => return Err(error),
            },
        };
        let Some(first) = first else {
            headers()?;
            return self.applicationRef.reply(response, None, status);
        };
        let content_type = inferContentType(&first);
        let first = toResponseChunk(first)?;
        headers()?;
        let has_type = self
            .applicationRef
            .getHeader(response, "content-type")
            .is_some();
        if !has_type && web.is_none() {
            self.applicationRef
                .setHeader(response, "content-type", content_type)?;
        }
        let mut readable = toReadable(iterator, first).untilClosed(cancellation);
        if web.is_none()
            && let Some(length) = body
                .headers()
                .get("content-length")
                .filter(|values| values.len() == 1)
                .and_then(|values| values[0].parse().ok())
        {
            readable = readable.withLength(length);
        }
        self.applicationRef
            .stream(response.clone(), readable, status)
            .await
    }
    pub async fn sse(
        &self,
        body: crate::router::streaming_body::StreamingBody,
        response: &ResponseRef,
        request: &crate::adapters::HttpRequest,
        status: Option<u16>,
    ) -> Result<(), String> {
        self.sseValue(Arc::new(body), response, request, status)
            .await
    }
    pub async fn sseValue(
        &self,
        body: Instance,
        response: &ResponseRef,
        request: &crate::adapters::HttpRequest,
        status: Option<u16>,
    ) -> Result<(), String> {
        self.sseValueWithLimit(body, response, request, status, None)
            .await
    }
    pub async fn sseValueWithLimit(
        &self,
        body: Instance,
        response: &ResponseRef,
        request: &crate::adapters::HttpRequest,
        status: Option<u16>,
        maxPendingDataLength: Option<usize>,
    ) -> Result<(), String> {
        self.sseValueWithLimitTyped(body, response, request, status, maxPendingDataLength)
            .await
            .map_err(|error| match error {
                crate::exceptions::base_exception_filter::HttpError::Unknown(message) => message,
                other => format!("{other:?}"),
            })
    }
    pub(crate) async fn sseValueWithLimitTyped(
        &self,
        body: Instance,
        response: &ResponseRef,
        request: &crate::adapters::HttpRequest,
        status: Option<u16>,
        maxPendingDataLength: Option<usize>,
    ) -> Result<(), crate::exceptions::base_exception_filter::HttpError> {
        use super::streaming_body::{StreamingBody, openStreamingBody, toReadable};
        use crate::exceptions::base_exception_filter::HttpError;
        let cancellation = requestClose(request);
        if cancellation.isCancelled() {
            if let Some(stream) = body.downcast_ref::<crate::NativeResultStream>() {
                stream.cancelUnstarted();
            } else {
                crate::helpers::destroy_unsent_body::destroyUnsentBody(&body).await;
            }
            return Ok(());
        }
        if self.applicationRef.isHeadersSent(response) {
            crate::helpers::destroy_unsent_body::destroyUnsentBody(&body).await;
            return Ok(());
        }
        let prepared = async {
            if let Some(stream) = body.downcast_ref::<crate::NativeResultStream>() {
                let stream = super::sse_stream::prepareResultStream(stream).await?;
                let source = super::sse_stream::ResultEventSource::new(stream);
                openStreamingBody(&StreamingBody::new(super::sse_stream::SseBody::new(source)))
                    .map_err(HttpError::Unknown)
            } else if let Some(source) = body.downcast_ref::<StreamingBody>() {
                let mut iterator = openStreamingBody(source).map_err(HttpError::Unknown)?;
                if let Some(limit) = maxPendingDataLength {
                    iterator.setSsePendingDataLength(limit);
                }
                super::sse_stream::prepareSseBody(iterator)
                    .await
                    .map_err(HttpError::Unknown)
            } else {
                Err(HttpError::Unknown(
                    "SSE handler must return StreamingBody or NativeResultStream".into(),
                ))
            }
        }
        .await;
        if cancellation.isCancelled() {
            return Ok(());
        }
        let iterator = prepared?;
        // A producer can change the response during preflight.
        let status = {
            let state = response.lock().unwrap();
            if state.sent || state.ended {
                return Ok(());
            }
            state.status.or(status).or(Some(200))
        };
        // Only publish SSE headers after ready errors were sent to the normal
        // exception pipeline. An idle producer must not delay header commit.
        self.applicationRef
            .setHeader(response, "content-type", "text/event-stream")
            .map_err(HttpError::Unknown)?;
        self.applicationRef
            .setHeader(
                response,
                "cache-control",
                "private, no-cache, no-store, must-revalidate, max-age=0, no-transform",
            )
            .map_err(HttpError::Unknown)?;
        self.applicationRef
            .setHeader(response, "pragma", "no-cache")
            .map_err(HttpError::Unknown)?;
        self.applicationRef
            .setHeader(response, "expires", "0")
            .map_err(HttpError::Unknown)?;
        self.applicationRef
            .setHeader(response, "x-accel-buffering", "no")
            .map_err(HttpError::Unknown)?;
        // HTTP/2 and HTTP/3 prohibit hop-by-hop headers. HTTP/1.0 only
        // keeps a connection alive on opt-in. Respect explicit client close.
        let version = request.extensions.get::<hyper::Version>();
        let version = version
            .as_deref()
            .copied()
            .unwrap_or(hyper::Version::HTTP_11);
        if matches!(version, hyper::Version::HTTP_10 | hyper::Version::HTTP_11)
            && let Some(socket) = request.extensions.get::<SseSocketSetup>()
        {
            (socket.0)().map_err(HttpError::Unknown)?;
        }
        let connection_has = |token: &str| {
            request
                .headerValues("connection")
                .flat_map(|line| line.split(','))
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        };
        let server_close = self
            .applicationRef
            .getHeader(response, "connection")
            .is_some_and(|lines| {
                lines
                    .iter()
                    .flat_map(|line| line.split(','))
                    .any(|part| part.trim().eq_ignore_ascii_case("close"))
            });
        if matches!(version, hyper::Version::HTTP_10 | hyper::Version::HTTP_11)
            && (server_close || connection_has("close"))
        {
            self.applicationRef
                .setHeader(response, "connection", "close")
                .map_err(HttpError::Unknown)?;
        } else if version == hyper::Version::HTTP_11
            || (version == hyper::Version::HTTP_10 && connection_has("keep-alive"))
        {
            self.applicationRef
                .setHeader(response, "connection", "keep-alive")
                .map_err(HttpError::Unknown)?;
        } else {
            self.applicationRef
                .removeHeader(response, "connection")
                .map_err(HttpError::Unknown)?;
        }
        if request.method == "HEAD" {
            drop(iterator);
            return self
                .applicationRef
                .reply(response, None, status)
                .map_err(HttpError::Unknown);
        }
        self.applicationRef
            .stream(
                response.clone(),
                toReadable(iterator, vec![b'\n']).untilClosed(cancellation),
                status,
            )
            .await
            .map_err(HttpError::Unknown)
    }
    pub(crate) fn redirectResult(result: &Instance) -> Option<RedirectResponse> {
        use crate::adapters::HttpValue;
        if let Some(value) = result.downcast_ref::<RedirectResponse>() {
            return Some(value.clone());
        }
        // Interceptors and Json<T> handlers may return a plain object whose
        // URL and status override the decorator independently.
        let (url, status) =
            if let Some(HttpValue::Object(fields)) = result.downcast_ref::<HttpValue>() {
                let url = match fields.get("url") {
                    Some(HttpValue::String(url)) => Some(url.as_str()),
                    _ => None,
                };
                (
                    url,
                    fields
                        .get("statusCode")
                        .and_then(HttpValue::exact_integer)
                        .and_then(|code| u16::try_from(code).ok()),
                )
            } else {
                let fields = result.downcast_ref::<serde_json::Value>()?.as_object()?;
                (
                    fields.get("url").and_then(|v| v.as_str()),
                    fields
                        .get("statusCode")
                        .and_then(|v| v.as_u64())
                        .and_then(|code| u16::try_from(code).ok()),
                )
            };
        Some(RedirectResponse {
            url: url.unwrap_or_default().to_owned(),
            statusCode: status,
        })
    }
    pub async fn redirect(
        &self,
        result: Option<RedirectResponse>,
        response: &ResponseRef,
        default: RedirectResponse,
    ) -> Result<(), String> {
        let status = result
            .as_ref()
            .and_then(|r| r.statusCode)
            .filter(|status| *status != 0)
            .or_else(|| default.statusCode.filter(|status| *status != 0))
            .unwrap_or(302);
        let url = result
            .as_ref()
            .map(|r| r.url.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(&default.url);
        self.applicationRef.redirect(response, status, url)
    }
    pub fn transformToResult<K, R: ResponseInput<K>>(
        &self,
        result: R,
    ) -> impl Future<Output = R::Output> + use<K, R> {
        result.resolve()
    }
    pub async fn resolveResult(&self, result: Instance) -> Result<Instance, String> {
        resolve_handler_result(result).await
    }
    pub fn getStatusByMethod(&self, method: &str) -> u16 {
        if method == "POST" { 201 } else { 200 }
    }
    pub fn setHeaders(
        &self,
        response: &ResponseRef,
        headers: &[CustomHeader],
    ) -> Result<(), String> {
        for h in headers {
            let value = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (h.value)()))
                .map_err(|_| "response header callback panicked".to_owned())?;
            self.applicationRef.setHeader(response, &h.name, &value)?
        }
        Ok(())
    }
    pub fn setStatus(&self, response: &ResponseRef, status: u16) -> Result<(), String> {
        self.applicationRef.status(response, status)
    }
}

use nest_common::contracts::http::{CloseSubscription, RequestCancellation};
/// One shared close source for pipelined HTTP/1. A stream-local response
/// signal is the fallback on transports that do not expose a socket.
pub fn pickCloseSource(
    socket: Option<&RequestCancellation>,
    response: Option<&RequestCancellation>,
) -> Option<RequestCancellation> {
    socket.or(response).cloned()
}
pub fn onceClosed(
    source: &RequestCancellation,
    callback: impl FnOnce() + Send + 'static,
) -> CloseSubscription {
    source.onceClosed(callback)
}

/// A platform can supply its HTTP/1 connection lease and optional socket
/// tuning without exposing a socket to the controller or modifying HTTP/2.
pub struct ConnectionClose(pub RequestCancellation);
pub struct SseSocketSetup(pub Arc<dyn Fn() -> Result<(), String> + Send + Sync>);
pub(crate) fn requestClose(request: &crate::adapters::HttpRequest) -> RequestCancellation {
    let response = request.cancellation();
    if let Some(socket) = request.extensions.get::<ConnectionClose>()
        && let Some(source) = pickCloseSource(Some(&socket.0), None)
    {
        response.linkCloseSource(&source);
    }
    response
}
