use crate::{
    contracts::http::{Headers, HttpValue, ResponseRef},
    contracts::instance::Instance,
    interfaces::http::HttpResponseWriter,
};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};
/// A latched fatal producer error, observable independently of body polling.
/// External transports may subscribe and abort the affected stream/connection.
pub type BodyAbortSignal = tokio::sync::watch::Receiver<bool>;
/// Callback bridge for event-based producers. Only the first failure is
/// observable. A late event after cancellation must not panic the producer.
pub fn streamErrorChannel() -> (
    Arc<dyn Fn(String) + Send + Sync>,
    tokio::sync::oneshot::Receiver<String>,
) {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let pending = Mutex::new(Some(sender));
    let notify = move |error| {
        let sender = pending.lock().unwrap().take();
        if let Some(sender) = sender {
            let _ = sender.send(error);
        }
    };
    (Arc::new(notify), receiver)
}
pub type ChunkFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<HttpValue>, String>> + Send + 'a>>;
pub type StreamErrorHandler =
    Arc<dyn Fn(&str, &ResponseRef, &dyn HttpResponseWriter) -> Result<(), String> + Send + Sync>;
/// Pull-based native source. A transport only requests the next chunk once
/// the preceding one has been accepted. `cancel` must be non-blocking.
pub trait BodySource: Send {
    /// Push-based sources can expose the first producer error before the
    /// first read. A closed channel without a message is normal completion.
    fn listenForStreamError(&mut self) -> Option<tokio::sync::oneshot::Receiver<String>> {
        None
    }
    fn next(&mut self) -> ChunkFuture<'_>;
    fn cancel(&mut self);
    /// Optional SSE producer backlog configuration. Pull-only body sources
    /// have no queued events and therefore need no backlog policy.
    fn setSsePendingDataLength(&mut self, _limit: usize) {}
    fn abortSignal(&self) -> Option<BodyAbortSignal> {
        None
    }
}
struct SharedBody {
    error: Mutex<Option<tokio::sync::oneshot::Receiver<String>>>,
    source: Mutex<Option<Box<dyn BodySource>>>,
}
#[derive(Clone)]
pub struct StreamingBody {
    state: Arc<SharedBody>,
    headers: Headers,
    errorHandler: Option<StreamErrorHandler>,
}
impl StreamingBody {
    pub fn new(mut source: impl BodySource + 'static) -> Self {
        let error = source.listenForStreamError();
        Self {
            state: Arc::new(SharedBody {
                error: Mutex::new(error),
                source: Mutex::new(Some(Box::new(source))),
            }),
            headers: Headers::new(),
            errorHandler: None,
        }
    }
    pub(crate) fn pendingAbortSignal(&self) -> Option<BodyAbortSignal> {
        self.state
            .source
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|source| source.abortSignal())
    }
    pub fn fromValues(values: Vec<HttpValue>) -> Self {
        Self::new(Values(values.into_iter()))
    }
    pub fn withHeaders(mut self, headers: Headers) -> Self {
        self.headers = headers;
        self
    }
    pub fn headers(&self) -> &Headers {
        &self.headers
    }
    pub fn withErrorHandler(mut self, errorHandler: StreamErrorHandler) -> Self {
        self.errorHandler = Some(errorHandler);
        self
    }
    pub fn errorHandler(&self) -> Option<&StreamErrorHandler> {
        self.errorHandler.as_ref()
    }
}
struct Values(std::vec::IntoIter<HttpValue>);
impl BodySource for Values {
    fn next(&mut self) -> ChunkFuture<'_> {
        Box::pin(async { Ok(self.0.next()) })
    }
    fn cancel(&mut self) {
        self.0 = vec![].into_iter()
    }
}
pub struct WebResponse {
    pub status: u16,
    pub headers: Headers,
    pub body: Option<StreamingBody>,
    pub fetched: bool,
}
pub struct StreamingBodyIterator {
    error: Option<tokio::sync::oneshot::Receiver<String>>,
    source: Option<Box<dyn BodySource>>,
}
impl StreamingBodyIterator {
    pub fn abortSignal(&self) -> Option<BodyAbortSignal> {
        self.source.as_ref().and_then(|source| source.abortSignal())
    }
    pub fn setSsePendingDataLength(&mut self, limit: usize) {
        if let Some(source) = &mut self.source {
            source.setSsePendingDataLength(limit);
        }
    }
    pub async fn next(&mut self) -> Result<Option<HttpValue>, String> {
        let Some(source) = self.source.as_mut() else {
            return Ok(None);
        };
        let result = {
            let read = super::rethrow::invoke_callback(move || source.next());
            let mut read = std::pin::pin!(read);
            if let Some(error) = self.error.as_mut() {
                use futures_util::future::{Either, select};
                match select(error, read.as_mut()).await {
                    Either::Left((Ok(message), _)) => Err(message),
                    Either::Left((Err(_), pending)) => {
                        self.error = None;
                        pending.await.and_then(|result| result)
                    }
                    Either::Right((result, _)) => result.and_then(|result| result),
                }
            } else {
                read.await.and_then(|result| result)
            }
        };
        match result {
            Ok(Some(value)) => Ok(Some(value)),
            Ok(None) => {
                self.error.take();
                self.source.take();
                Ok(None)
            }
            Err(error) => {
                self.cancel();
                Err(error)
            }
        }
    }
    pub fn cancel(&mut self) {
        self.error.take();
        if let Some(mut source) = self.source.take() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| source.cancel()));
        }
    }
}
impl Drop for StreamingBodyIterator {
    fn drop(&mut self) {
        self.cancel()
    }
}
impl Drop for SharedBody {
    fn drop(&mut self) {
        if let Ok(source) = self.source.get_mut()
            && let Some(mut source) = source.take()
        {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| source.cancel()));
        }
    }
}
pub fn isWebResponse(value: &Instance) -> bool {
    value.is::<WebResponse>()
}
pub fn isStreamingBody(value: &Instance) -> bool {
    value.is::<StreamingBody>() || isWebResponse(value)
}
pub fn getSource(value: &Instance) -> Option<&StreamingBody> {
    value
        .downcast_ref::<StreamingBody>()
        .or_else(|| value.downcast_ref::<WebResponse>()?.body.as_ref())
}
pub fn isStreamingBodyConsumed(body: &StreamingBody) -> bool {
    body.state.source.lock().unwrap().is_none()
}
pub fn openStreamingBody(body: &StreamingBody) -> Result<StreamingBodyIterator, String> {
    body.state
        .source
        .lock()
        .unwrap()
        .take()
        .map(|source| StreamingBodyIterator {
            error: body.state.error.lock().unwrap().take(),
            source: Some(source),
        })
        .ok_or_else(|| "body has already been consumed".into())
}
pub async fn cancelStreamingBody(body: &StreamingBody) {
    if let Ok(mut iterator) = openStreamingBody(body) {
        iterator.cancel()
    }
}
pub fn json(value: &HttpValue) -> Result<String, String> {
    fn quote(s: &str) -> String {
        let mut out = String::from("\"");
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{0008}' => out.push_str("\\b"),
                '\u{000c}' => out.push_str("\\f"),
                c if c < ' ' => out.push_str(&format!("\\u{:04x}", c as u32)),
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }
    match value {
        HttpValue::Null => Ok("null".into()),
        HttpValue::Bool(v) => Ok(v.to_string()),
        HttpValue::Number(v) => Ok(if !v.is_finite() {
            "null".into()
        } else if *v == 0.0 {
            "0".into()
        } else if v.abs() >= 1e21 {
            format!("{v:e}").replace('e', "e+")
        } else if v.abs() < 1e-6 {
            format!("{v:e}")
        } else {
            v.to_string()
        }),
        HttpValue::Integer(v) => Ok(v.to_string()),
        HttpValue::Unsigned(v) => Ok(v.to_string()),
        HttpValue::String(v) => Ok(quote(v)),
        HttpValue::Bytes(v) => Ok(format!(
            "[{}]",
            v.iter().map(u8::to_string).collect::<Vec<_>>().join(",")
        )),
        HttpValue::Array(v) => Ok(format!(
            "[{}]",
            v.iter().map(json).collect::<Result<Vec<_>, _>>()?.join(",")
        )),
        HttpValue::Object(v) => Ok(format!(
            "{{{}}}",
            v.iter()
                .map(|(k, v)| Ok(format!("{}:{}", quote(k), json(v)?)))
                .collect::<Result<Vec<_>, String>>()?
                .join(",")
        )),
    }
}
pub fn toResponseChunk(value: HttpValue) -> Result<Vec<u8>, String> {
    match value {
        HttpValue::String(s) => Ok(s.into_bytes()),
        HttpValue::Bytes(b) => Ok(b),
        v => Ok(format!("{}\n", json(&v)?).into_bytes()),
    }
}
pub fn inferContentType(value: &HttpValue) -> &'static str {
    match value {
        HttpValue::String(_) => "text/plain; charset=utf-8",
        HttpValue::Bytes(_) => "application/octet-stream",
        _ => "application/x-ndjson",
    }
}
/// Fetch metadata before any transport-specific Connection filtering.
pub fn webResponseHeaders(response: &WebResponse) -> Headers {
    collectWebHeaders(response, false)
}
pub fn getWebResponseHeaders(response: &WebResponse) -> Headers {
    collectWebHeaders(response, true)
}
fn collectWebHeaders(response: &WebResponse, strip_nominated: bool) -> Headers {
    let decoded = response.fetched
        && response
            .headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("content-encoding"));
    let mut nominated = std::collections::HashSet::new();
    if response.fetched && strip_nominated {
        for (_, values) in response
            .headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("connection"))
        {
            for value in values {
                nominated.extend(
                    value
                        .split(',')
                        .map(|name| name.trim().to_ascii_lowercase()),
                );
            }
        }
    }
    let mut headers = Headers::new();
    for (key, values) in &response.headers {
        let name = key.to_ascii_lowercase();
        if name == "set-cookie"
            || (response.fetched
                && (nominated.contains(&name)
                    || matches!(
                        name.as_str(),
                        "connection"
                            | "keep-alive"
                            | "proxy-connection"
                            | "te"
                            | "trailer"
                            | "transfer-encoding"
                            | "upgrade"
                    )))
            || (decoded && matches!(name.as_str(), "content-encoding" | "content-length"))
        {
            continue;
        }
        headers
            .entry(name)
            .or_default()
            .extend(values.iter().cloned());
    }
    headers
}
#[derive(Default)]
enum EndState {
    #[default]
    Open,
    Queued(Vec<u8>),
    Closed,
}
/// A producer can enqueue a final message until the consumer observes EOF.
/// No response or request lease is retained by the writer.
#[derive(Clone, Default)]
pub struct StreamEnd(Arc<Mutex<EndState>>);
impl StreamEnd {
    pub fn send(&self, bytes: Vec<u8>) -> Result<(), String> {
        let mut state = self.0.lock().unwrap();
        if !matches!(*state, EndState::Open) {
            return Err("stream already ended".into());
        }
        *state = EndState::Queued(bytes);
        Ok(())
    }
    fn close(&self) -> Option<Vec<u8>> {
        match std::mem::replace(&mut *self.0.lock().unwrap(), EndState::Closed) {
            EndState::Queued(bytes) => Some(bytes),
            _ => None,
        }
    }
}
pub struct Readable {
    writes: usize,
    close: Option<super::http::RequestCancellation>,
    end: StreamEnd,
    first: Option<Vec<u8>>,
    iterator: StreamingBodyIterator,
    length: Option<u64>,
    max_chunk_bytes: Option<usize>,
}
impl Drop for Readable {
    fn drop(&mut self) {
        self.end.close();
    }
}
impl Readable {
    pub fn endHandle(&self) -> StreamEnd {
        self.end.clone()
    }
    /// Set the final message before handing a known-length body to the transport.
    pub fn endWith(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        if self.max_chunk_bytes.is_some_and(|n| bytes.len() > n) {
            return Err("final chunk exceeds the configured byte limit".into());
        }
        let length = self
            .length
            .map(|len| {
                len.checked_add(bytes.len() as u64)
                    .ok_or("body length overflow")
            })
            .transpose()?;
        self.end.send(bytes)?;
        self.length = length;
        Ok(())
    }
    /// Platforms should observe this concurrently with socket writes, rather
    /// than waiting until the next body chunk is requested.
    pub fn abortSignal(&self) -> Option<BodyAbortSignal> {
        self.iterator.abortSignal()
    }
    /// Exact wire length, when a source can guarantee it. Transport checks it.
    pub fn withLength(mut self, length: u64) -> Self {
        self.length = Some(length);
        self
    }
    pub fn length(&self) -> Option<u64> {
        self.length
    }
    /// Both the first chunk and subsequent reads must observe transport close.
    pub fn untilClosed(mut self, close: super::http::RequestCancellation) -> Self {
        self.close = Some(close);
        self
    }
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, String> {
        use futures_util::future::{Either, select};
        let Some(close) = self.close.clone() else {
            return self.readChunk().await;
        };
        let result = {
            let closed = std::pin::pin!(close.cancelled());
            let chunk = std::pin::pin!(self.readChunk());
            match select(closed, chunk).await {
                Either::Left(_) => None,
                Either::Right((value, _)) => Some(value),
            }
        };
        if let Some(value) = result {
            return value;
        }
        self.end.close();
        self.first.take();
        self.iterator.cancel();
        Ok(None)
    }
    async fn readChunk(&mut self) -> Result<Option<Vec<u8>>, String> {
        // Pull serialization already enforces one outstanding write. Yield
        // periodically even if source and transport are both always ready.
        if self.writes == 1024 {
            tokio::task::yield_now().await;
            self.writes = 0;
        }
        self.writes += 1;
        let chunk = if let Some(first) = self.first.take() {
            Some(first)
        } else {
            match self
                .iterator
                .next()
                .await
                .and_then(|value| value.map(toResponseChunk).transpose())
            {
                Ok(Some(bytes)) => Some(bytes),
                Ok(None) => self.end.close(),
                Err(error) => {
                    self.end.close();
                    return Err(error);
                }
            }
        };
        if chunk
            .as_ref()
            .is_some_and(|v| self.max_chunk_bytes.is_some_and(|n| v.len() > n))
        {
            self.end.close();
            self.iterator.cancel();
            return Err("encoded event exceeds configured SSE byte limit".into());
        }
        Ok(chunk)
    }
    /// Zero disables this per-chunk limit; the producer queue remains independently bounded.
    pub fn withMaxChunkBytes(mut self, limit: usize) -> Self {
        self.max_chunk_bytes = (limit != 0).then_some(limit);
        self
    }
}
pub fn toReadable(iterator: StreamingBodyIterator, firstChunk: Vec<u8>) -> Readable {
    Readable {
        writes: 0,
        close: None,
        end: StreamEnd::default(),
        first: Some(firstChunk),
        iterator,
        length: None,
        max_chunk_bytes: None,
    }
}
