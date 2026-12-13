use crate::{
    adapters::HttpValue,
    router::streaming_body::{BodySource, ChunkFuture, json},
};
pub use nest_common::contracts::sse_body::*;
/// Bridge a native business-result stream into SSE without buffering the stream.
/// Object results supply event fields. A typed MessageEvent can carry arbitrary data.
pub(crate) struct ResultEventSource {
    stream: Option<crate::NativeValueStream>,
}
impl ResultEventSource {
    pub(crate) fn new(stream: crate::NativeValueStream) -> Self {
        Self {
            stream: Some(stream),
        }
    }
    pub(crate) fn toMessage(
        value: &crate::injector::instance_wrapper::Instance,
    ) -> Result<MessageEvent, String> {
        if let Some(event) = value.downcast_ref::<MessageEvent>() {
            return Ok(event.clone());
        }
        let converted;
        let data = if let Some(json) = value.downcast_ref::<serde_json::Value>() {
            converted = nest_common::contracts::json_value::from_json(json.clone())?;
            Some(&converted)
        } else {
            value.downcast_ref::<HttpValue>()
        };
        if let Some(data) = data {
            if let HttpValue::Object(fields) = data {
                let text = |key| match fields.get(key) {
                    None | Some(HttpValue::Null) => Ok(None),
                    Some(HttpValue::String(value)) => Ok(Some(value.clone())),
                    Some(value @ (HttpValue::Number(_) | HttpValue::Integer(_) | HttpValue::Unsigned(_)))
                        if matches!(key, "id" | "type") =>
                    {
                        json(value).map(Some)
                    }
                    Some(_) => Err(format!("invalid SSE event {key}")),
                };
                let retry = match fields.get("retry") {
                    None | Some(HttpValue::Null) => None,
                    Some(HttpValue::Integer(value)) => {
                        Some(u64::try_from(*value).map_err(|_| "invalid SSE event retry")?)
                    }
                    Some(HttpValue::Unsigned(value)) => Some(*value),
                    Some(HttpValue::Number(value))
                        if (0.0..u64::MAX as f64).contains(value) && value.fract() == 0.0 =>
                    {
                        Some(*value as u64)
                    }
                    Some(_) => return Err("invalid SSE event retry".into()),
                };
                return Ok(MessageEvent {
                    r#type: text("type")?,
                    id: text("id")?,
                    retry,
                    comment: text("comment")?,
                    data: fields.get("data").cloned(),
                });
            }
            return Ok(MessageEvent {
                data: Some(data.clone()),
                ..Default::default()
            });
        }
        if let Some(data) = value.downcast_ref::<String>() {
            return Ok(MessageEvent {
                data: Some(HttpValue::String(data.clone())),
                ..Default::default()
            });
        }
        Err("SSE stream value must be a MessageEvent, String, JSON or HttpValue".into())
    }
    fn errorMessage(error: &crate::exceptions::base_exception_filter::HttpError) -> String {
        use crate::exceptions::base_exception_filter::HttpError;
        match error.responseError() {
            HttpError::Exception { response: HttpValue::String(message), .. } => message.clone(),
            HttpError::Exception { response: HttpValue::Object(body), .. } => {
                match body.get("message") { Some(HttpValue::String(message)) => message.clone(), _ => "Request failed".into() }
            }
            HttpError::Http { status, .. } if (400..600).contains(status) => crate::exceptions::base_exception_filter::BaseExceptionFilter::publicHttpErrorMessage(error),
            _ => "Internal server error".into(),
        }
    }
    fn errorEvent(&mut self, data: String) -> Option<MessageEvent> {
        self.stream.take();
        Some(MessageEvent {
            r#type: Some("error".into()),
            data: Some(HttpValue::String(data)),
            ..Default::default()
        })
    }
}
impl EventSource for ResultEventSource {
    fn next(&mut self) -> EventFuture<'_> {
        Box::pin(async {
            use futures_util::StreamExt;
            let Some(stream) = self.stream.as_mut() else {
                return Ok(None);
            };
            let item = crate::helpers::rethrow::invoke_callback(move || stream.next()).await;
            // After headers have been committed no HTTP filter can replace the
            // response. Send one SSE error event and close the source, keeping
            // unknown/internal exception details out of the response.
            match item {
                Ok(Some(Ok(value))) => {
                    if let Some(failure) = value.downcast_ref::<crate::RouteFailure>() {
                        return Ok(self.errorEvent(Self::errorMessage(&failure.0)));
                    }
                    match Self::toMessage(&value) {
                        Ok(event) => Ok(Some(event)),
                        Err(_) => Ok(self.errorEvent("Internal server error".into())),
                    }
                }
                Ok(None) => {
                    self.stream.take();
                    Ok(None)
                }
                Ok(Some(Err(_))) | Err(_) => Ok(self.errorEvent("Internal server error".into())),
            }
        })
    }
    fn cancel(&mut self) {
        self.stream.take();
    }
}

/// Retains the first asynchronous body read across the header commit boundary.
/// Polling and then dropping a borrowed next() future would lose state for
/// cancellation-sensitive producers. Own the iterator inside the future instead.
type FirstBodyRead = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = (
                    super::streaming_body::StreamingBodyIterator,
                    Result<Option<HttpValue>, String>,
                ),
            > + Send,
    >,
>;
struct PreparedSseBody {
    abort: Option<super::streaming_body::BodyAbortSignal>,
    pending: Option<FirstBodyRead>,
    iterator: Option<super::streaming_body::StreamingBodyIterator>,
    first: Option<HttpValue>,
}
impl BodySource for PreparedSseBody {
    fn abortSignal(&self) -> Option<super::streaming_body::BodyAbortSignal> {
        self.abort.clone()
    }
    fn next(&mut self) -> ChunkFuture<'_> {
        Box::pin(async move {
            if let Some(value) = self.first.take() {
                return Ok(Some(value));
            }
            // Keep the pending future in self until it finishes, so even an
            // interrupted read cannot leave a partially consumed producer.
            let result = if let Some(pending) = self.pending.as_mut() {
                let (iterator, result) = pending.await;
                self.pending.take();
                self.iterator = Some(iterator);
                result
            } else if let Some(iterator) = self.iterator.as_mut() {
                iterator.next().await
            } else {
                return Ok(None);
            };
            match result {
                Ok(Some(value)) => Ok(Some(value)),
                Ok(None) => {
                    self.iterator.take();
                    Ok(None)
                }
                Err(error) if error == PENDING_OVERFLOW => {
                    self.iterator.take();
                    Err(error)
                }
                Err(_) => {
                    // Headers have been committed. Do not pass a private error
                    // to the client, or attempt to replace the HTTP response.
                    self.iterator.take();
                    Ok(Some(HttpValue::String(
                        "event: error\ndata: Internal server error\n\n".into(),
                    )))
                }
            }
        })
    }
    fn cancel(&mut self) {
        self.pending.take();
        self.iterator.take();
        self.first.take();
    }
}
/// Give immediately ready errors to the HTTP exception pipeline, but do not
/// hold headers open waiting for an idle producer. Rust's pull stream has no
/// Node macrotask/microtask distinction; one readiness poll is the boundary.
pub(crate) async fn prepareSseBody(
    mut iterator: super::streaming_body::StreamingBodyIterator,
) -> Result<super::streaming_body::StreamingBodyIterator, String> {
    use std::{future::poll_fn, task::Poll};
    let abort = iterator.abortSignal();
    let mut pending: FirstBodyRead = Box::pin(async move {
        let result = iterator.next().await;
        (iterator, result)
    });
    let first = poll_fn(|cx| Poll::Ready(pending.as_mut().poll(cx))).await;
    let body = match first {
        Poll::Pending => PreparedSseBody {
            abort,
            pending: Some(pending),
            iterator: None,
            first: None,
        },
        Poll::Ready((iterator, result)) => PreparedSseBody {
            abort,
            pending: None,
            iterator: Some(iterator),
            first: result?,
        },
    };
    super::streaming_body::openStreamingBody(&super::streaming_body::StreamingBody::new(body))
}

/// Preflight the typed stream without losing its first emission or its future
/// state. Preserve native typed failures before any HTTP headers are sent.
pub(crate) async fn prepareResultStream(
    source: &crate::NativeResultStream,
) -> Result<crate::NativeValueStream, crate::exceptions::base_exception_filter::HttpError> {
    use crate::exceptions::base_exception_filter::HttpError;
    use futures_util::StreamExt;
    use std::task::Poll;
    let mut stream = source.takeStream().map_err(HttpError::Unknown)?;
    let borrowed = &mut stream;
    let first = crate::helpers::rethrow::invoke_callback(move || {
        std::future::poll_fn(move |cx| Poll::Ready(borrowed.as_mut().poll_next(cx)))
    })
    .await
    .map_err(HttpError::Unknown)?;
    Ok(match first {
        Poll::Pending => stream,
        Poll::Ready(None) => Box::pin(futures_util::stream::empty()) as crate::NativeValueStream,
        Poll::Ready(Some(Err(error))) => return Err(HttpError::Unknown(error)),
        Poll::Ready(Some(Ok(value))) => {
            if let Some(failure) = value.downcast_ref::<crate::RouteFailure>() {
                return Err(failure.0.clone());
            }
            ResultEventSource::toMessage(&value).map_err(HttpError::Unknown)?;
            Box::pin(futures_util::stream::iter([Ok(value)]).chain(stream))
                as crate::NativeValueStream
        }
    })
}
