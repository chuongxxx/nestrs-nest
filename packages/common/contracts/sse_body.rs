pub use super::message_event::MessageEvent;
use crate::{
    contracts::http::HttpValue,
    contracts::streaming_body::{BodySource, ChunkFuture, json},
};
fn serializeSseLines(value: &str, prefix: &str) -> String {
    value
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .split('\n')
        .map(|l| format!("{prefix}{l}\n"))
        .collect()
}
fn toDataString(data: &HttpValue) -> Result<String, String> {
    let text = match data {
        HttpValue::String(v) => v.clone(),
        v => json(v)?,
    };
    Ok(serializeSseLines(&text, "data: "))
}
fn toCommentString(comment: &str) -> String {
    serializeSseLines(comment, ": ")
}
fn formatMessage(message: &MessageEvent, generated_id: Option<&str>) -> Result<String, String> {
    fn sanitize(v: &str) -> String {
        v.replace(['\r', '\n'], "")
    }
    let mut out = String::new();
    if let Some(v) = message.r#type.as_ref().filter(|v| !v.is_empty()) {
        out.push_str(&format!("event: {}\n", sanitize(v)))
    }
    if let Some(v) = message.id.as_deref().or(generated_id) {
        out.push_str(&format!("id: {}\n", sanitize(v)))
    }
    if let Some(v) = message.retry {
        out.push_str(&format!("retry: {v}\n"))
    }
    if let Some(v) = &message.comment {
        out.push_str(&toCommentString(v))
    }
    if let Some(v) = message
        .data
        .as_ref()
        .filter(|v| !matches!(v, HttpValue::Null))
    {
        out.push_str(&toDataString(v)?)
    }
    out.push('\n');
    Ok(out)
}
fn isCommentOnly(message: &MessageEvent) -> bool {
    message.comment.is_some()
        && message.data.is_none()
        && message.r#type.is_none()
        && message.retry.is_none()
}
#[derive(Default)]
pub struct SseStream {
    lastEventId: u64,
}
impl SseStream {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn writeMessage(&mut self, message: &MessageEvent) -> Result<String, String> {
        let generated = if message.id.is_none() && !isCommentOnly(message) {
            self.lastEventId = self
                .lastEventId
                .checked_add(1)
                .ok_or("SSE event id exhausted")?;
            Some(self.lastEventId.to_string())
        } else { None };
        formatMessage(message, generated.as_deref())
    }
}
pub type EventFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<Option<MessageEvent>, String>> + Send + 'a>,
>;
pub trait EventSource: Send {
    fn next(&mut self) -> EventFuture<'_>;
    fn cancel(&mut self);
    fn setPendingDataLength(&mut self, _limit: usize) {}
    fn abortSignal(&self) -> Option<super::streaming_body::BodyAbortSignal> {
        None
    }
}
pub struct SseBody<S> {
    stream: SseStream,
    source: S,
    writes: usize,
}
impl<S: EventSource> SseBody<S> {
    pub fn new(source: S) -> Self {
        Self {
            stream: SseStream::new(),
            source,
            writes: 0,
        }
    }
}
impl<S: EventSource> BodySource for SseBody<S> {
    fn next(&mut self) -> ChunkFuture<'_> {
        Box::pin(async {
            use std::task::Poll;
            const MAX_WRITES_PER_TURN: usize = 1024;
            // Keep a hot producer from monopolizing its executor. Waiting on
            // the source already yields, so restart the budget on Pending.
            // Yield before dequeuing so cancelling this read never loses an event.
            if self.writes >= MAX_WRITES_PER_TURN {
                self.writes = 0;
                let mut yielded = false;
                std::future::poll_fn(|cx| {
                    if yielded { return Poll::Ready(()); }
                    yielded = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }).await;
            }
            let mut next = self.source.next();
            let writes = &mut self.writes;
            let event = std::future::poll_fn(|cx| {
                let result = next.as_mut().poll(cx);
                if result.is_pending() { *writes = 0; }
                result
            }).await?;
            let Some(event) = event else { return Ok(None) };
            *writes += 1;
            self.stream.writeMessage(&event).map(HttpValue::String).map(Some)
        })
    }
    fn cancel(&mut self) {
        self.source.cancel()
    }
    fn setSsePendingDataLength(&mut self, limit: usize) {
        self.source.setPendingDataLength(limit);
    }
    fn abortSignal(&self) -> Option<super::streaming_body::BodyAbortSignal> {
        self.source.abortSignal()
    }
}

/// Bounded push producer for native SSE. Both event count and encoded bytes
/// are limited; backpressure is propagated to senders instead of buffering
/// without bound. A disconnected consumer closes both wait paths.
#[derive(Clone)]
pub struct SseSender {
    tx: tokio::sync::mpsc::Sender<QueuedEvent>,
    budget: std::sync::Arc<tokio::sync::Semaphore>,
    maxBytes: u32,
}
struct QueuedEvent {
    event: MessageEvent,
    _permit: tokio::sync::OwnedSemaphorePermit,
}
pub struct SseReceiver {
    rx: tokio::sync::mpsc::Receiver<QueuedEvent>,
    budget: std::sync::Arc<tokio::sync::Semaphore>,
}
impl SseSender {
    pub fn channel(maxEvents: usize, maxPendingBytes: u32) -> Result<(Self, SseReceiver), String> {
        if maxEvents == 0
            || maxEvents > tokio::sync::Semaphore::MAX_PERMITS
            || maxPendingBytes == 0
            || maxPendingBytes as usize > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err("invalid SSE buffer limits".into());
        }
        let (tx, rx) = tokio::sync::mpsc::channel(maxEvents);
        let budget = std::sync::Arc::new(tokio::sync::Semaphore::new(maxPendingBytes as usize));
        Ok((
            Self {
                tx,
                budget: budget.clone(),
                maxBytes: maxPendingBytes,
            },
            SseReceiver { rx, budget },
        ))
    }
    pub async fn send(&self, event: MessageEvent) -> Result<(), String> {
        let bytes = formatMessage(&event, None)?
            .len()
            .checked_add(32)
            .ok_or("SSE event size overflow")?;
        let bytes = u32::try_from(bytes).map_err(|_| "SSE event too large")?;
        if bytes > self.maxBytes {
            return Err("SSE event exceeds pending byte limit".into());
        }
        let permit = self
            .budget
            .clone()
            .acquire_many_owned(bytes)
            .await
            .map_err(|_| "SSE receiver closed")?;
        self.tx
            .send(QueuedEvent {
                event,
                _permit: permit,
            })
            .await
            .map_err(|_| "SSE receiver closed".into())
    }
    pub async fn closed(&self) {
        self.tx.closed().await;
    }
}
impl EventSource for SseReceiver {
    fn next(&mut self) -> EventFuture<'_> {
        Box::pin(async { Ok(self.rx.recv().await.map(|item| item.event)) })
    }
    fn cancel(&mut self) {
        self.budget.close();
        self.rx.close();
        while self.rx.try_recv().is_ok() {}
    }
}
impl Drop for SseReceiver {
    fn drop(&mut self) {
        self.budget.close();
    }
}
/// Default upstream pending-event data budget, in UTF-16 code units.
pub const DEFAULT_MAX_PENDING_DATA_LENGTH: usize = 4 * 1024 * 1024;
#[doc(hidden)]
pub const PENDING_OVERFLOW: &str = "SSE producer exceeded pending data limit";

fn getLength(value: &str) -> usize {
    value.encode_utf16().count()
}
fn getDataLength(event: &MessageEvent) -> Result<usize, String> {
    let data = match &event.data {
        None | Some(HttpValue::Null) => 0,
        Some(HttpValue::String(value)) => getLength(value),
        Some(value) => getLength(&json(value)?),
    };
    let mut length = data;
    for field in [&event.comment, &event.r#type, &event.id]
        .into_iter()
        .flatten()
    {
        length = length
            .checked_add(getLength(field))
            .ok_or("SSE pending data length overflow")?;
    }
    Ok(length.max(16))
}

struct PushQueueState {
    limit: usize,
    pending: usize,
    count: usize,
    overflow: bool,
    closed: bool,
    senders: usize,
    events: std::collections::VecDeque<PushEvent>,
}
struct PushQueue {
    state: std::sync::Mutex<PushQueueState>,
    wake: tokio::sync::Notify,
    abort: tokio::sync::watch::Sender<bool>,
}
struct PushEvent {
    event: MessageEvent,
    length: usize,
}
/// Non-blocking native push producer. Unlike the legacy bounded SseSender,
/// this mode disconnects a slow reader instead of blocking event producers.
/// Pending events include the in-flight event until the next transport read.
pub struct SsePushSender {
    queue: std::sync::Arc<PushQueue>,
}
impl Clone for SsePushSender {
    fn clone(&self) -> Self {
        self.queue.state.lock().unwrap().senders += 1;
        Self {
            queue: self.queue.clone(),
        }
    }
}
impl Drop for SsePushSender {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock().unwrap();
        state.senders -= 1;
        if state.senders == 0 {
            drop(state);
            self.queue.wake.notify_one();
        }
    }
}
pub struct SsePushReceiver {
    queue: std::sync::Arc<PushQueue>,
    in_flight: Option<usize>,
}
impl SsePushSender {
    pub fn defaultChannel() -> (Self, SsePushReceiver) {
        Self::channel(DEFAULT_MAX_PENDING_DATA_LENGTH)
    }
    /// A zero limit explicitly opts out of the pending-data budget, as in NestJS.
    /// Prefer a finite limit for production. The Sse route option overrides
    /// the initial budget when the receiver is installed in a response.
    pub fn channel(maxPendingDataLength: usize) -> (Self, SsePushReceiver) {
        let queue = std::sync::Arc::new(PushQueue {
            state: std::sync::Mutex::new(PushQueueState {
                limit: maxPendingDataLength,
                pending: 0,
                count: 0,
                overflow: false,
                closed: false,
                senders: 1,
                events: std::collections::VecDeque::new(),
            }),
            wake: tokio::sync::Notify::new(),
            abort: tokio::sync::watch::channel(false).0,
        });
        (
            Self {
                queue: queue.clone(),
            },
            SsePushReceiver {
                queue,
                in_flight: None,
            },
        )
    }
    pub fn send(&self, event: MessageEvent) -> Result<(), String> {
        let length = getDataLength(&event)?;
        let mut state = self.queue.state.lock().unwrap();
        if state.overflow {
            return Err(PENDING_OVERFLOW.into());
        }
        if state.closed {
            return Err("SSE receiver closed".into());
        }
        let pending = state
            .pending
            .checked_add(length)
            .ok_or("SSE pending data length overflow")?;
        // One large event on an otherwise idle stream is not backlog. Once
        // another event is outstanding, enforce the limit on the total queue.
        if state.limit != 0 && state.count != 0 && pending > state.limit {
            state.overflow = true;
            // Release queued events now, even if the response will not poll
            // the body again until its socket is writable.
            state.events.clear();
            state.pending = 0;
            state.count = 0;
            let limit = state.limit;
            drop(state);
            self.queue.overflow(limit);
            return Err(PENDING_OVERFLOW.into());
        }
        let count = state
            .count
            .checked_add(1)
            .ok_or("SSE pending event count overflow")?;
        state.events.push_back(PushEvent { event, length });
        state.pending = pending;
        state.count = count;
        drop(state);
        self.queue.wake.notify_one();
        Ok(())
    }
    pub fn pendingDataLength(&self) -> usize {
        self.queue.state.lock().unwrap().pending
    }
    pub fn isClosed(&self) -> bool {
        let state = self.queue.state.lock().unwrap();
        state.closed || state.overflow
    }
}
impl PushQueue {
    fn overflow(&self, limit: usize) {
        // Both wakeups and user loggers can synchronously re-enter the queue.
        self.abort.send_replace(true);
        self.wake.notify_one();
        crate::Logger::new("RouterResponseController").warn(format!(
            "SSE client disconnected after exceeding maxPendingDataLength ({limit})."
        ));
    }
}
impl SsePushReceiver {
    fn acknowledge(&mut self) {
        if let Some(length) = self.in_flight.take() {
            let mut state = self.queue.state.lock().unwrap();
            state.pending = state.pending.saturating_sub(length);
            state.count = state.count.saturating_sub(1);
        }
    }
}
impl EventSource for SsePushReceiver {
    fn abortSignal(&self) -> Option<super::streaming_body::BodyAbortSignal> {
        Some(self.queue.abort.subscribe())
    }
    fn next(&mut self) -> EventFuture<'_> {
        Box::pin(async move {
            self.acknowledge();
            let queue = self.queue.clone();
            loop {
                {
                    let mut state = queue.state.lock().unwrap();
                    if state.closed {
                        return Ok(None);
                    }
                    if state.overflow {
                        state.closed = true;
                        return Err(PENDING_OVERFLOW.into());
                    }
                    if let Some(item) = state.events.pop_front() {
                        self.in_flight = Some(item.length);
                        return Ok(Some(item.event));
                    }
                    if state.senders == 0 {
                        state.closed = true;
                        return Ok(None);
                    }
                }
                // notify_one stores a permit when no reader is polling, so
                // an event arriving between the state check and await is not lost.
                queue.wake.notified().await;
            }
        })
    }
    fn cancel(&mut self) {
        let mut state = self.queue.state.lock().unwrap();
        state.closed = true;
        state.events.clear();
        state.pending = 0;
        state.count = 0;
        self.in_flight = None;
    }
    fn setPendingDataLength(&mut self, limit: usize) {
        let mut state = self.queue.state.lock().unwrap();
        state.limit = limit;
        if limit != 0 && state.count > 1 && state.pending > limit {
            state.overflow = true;
            state.events.clear();
            state.pending = 0;
            state.count = 0;
            drop(state);
            self.queue.overflow(limit);
        }
    }
}
impl Drop for SsePushReceiver {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl crate::contracts::streaming_body::StreamingBody {
    pub fn fromEvents(source: impl EventSource + 'static) -> Self {
        Self::new(SseBody::new(source))
    }
}
