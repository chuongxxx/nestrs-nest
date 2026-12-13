use super::{
    execution_context_host::ExecutionContextHost, instance::Instance, native_response::RouteFailure,
};
use std::{future::Future, pin::Pin, sync::Arc};
pub type InterceptorFuture = Pin<Box<dyn Future<Output = Result<Instance, String>> + Send>>;
pub type CallHandler = Arc<dyn Fn() -> InterceptorFuture + Send + Sync>;
pub type NestInterceptor =
    Arc<dyn Fn(ExecutionContextHost, CallHandler) -> InterceptorFuture + Send + Sync>;
/// An owned, pull-driven stream of handler values. This is the native equivalent
/// of a multi-emission Observable; it is distinct from a streaming HTTP body.
/// Dropping a consumer drops the underlying stream and cancels further polling.
pub type NativeValueStream =
    Pin<Box<dyn futures_util::Stream<Item = Result<Instance, String>> + Send + 'static>>;
struct LeasedValueStream {
    stream: NativeValueStream,
    lease: Option<Box<dyn Send>>,
}
impl futures_util::Stream for LeasedValueStream {
    type Item = Result<Instance, String>;
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let result = self.stream.as_mut().poll_next(cx);
        if matches!(&result, std::task::Poll::Ready(None | Some(Err(_)))) {
            self.lease.take();
        }
        result
    }
}
/// An Observable terminates at its first error or completion. Ensure even a
/// caller-provided Rust Stream that yields again after Err/None cannot revive
/// an expired continuation or continue producing values after an error.
struct TerminalResultStream(Option<NativeValueStream>);
impl futures_util::Stream for TerminalResultStream {
    type Item = Result<Instance, String>;
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let Some(source) = self.0.as_mut() else {
            return std::task::Poll::Ready(None);
        };
        let result = source.as_mut().poll_next(cx);
        if matches!(&result, std::task::Poll::Ready(None | Some(Err(_)))) {
            self.0.take();
        }
        result
    }
}
type NativeStreamFactory = Arc<dyn Fn() -> NativeValueStream + Send + Sync>;

enum NativeStreamSource {
    Owned(NativeValueStream),
    Cold(NativeStreamFactory),
}

pub struct NativeResultStream {
    source: std::sync::Mutex<Option<NativeStreamSource>>,
}
impl NativeResultStream {
    pub fn new(
        stream: impl futures_util::Stream<Item = Result<Instance, String>> + Send + 'static,
    ) -> Self {
        Self {
            source: std::sync::Mutex::new(Some(NativeStreamSource::Owned(Box::pin(stream)))),
        }
    }

    /// Build an independent producer on the first poll of each subscription.
    pub fn from_factory<S>(factory: impl Fn() -> S + Send + Sync + 'static) -> Self
    where
        S: futures_util::Stream<Item = Result<Instance, String>> + Send + 'static,
    {
        use futures_util::StreamExt;
        let factory = Arc::new(factory);
        let subscribe = move || {
            let factory = factory.clone();
            Box::pin(futures_util::stream::once(async move { factory() }).flatten())
                as NativeValueStream
        };
        Self {
            source: std::sync::Mutex::new(Some(NativeStreamSource::Cold(Arc::new(subscribe)))),
        }
    }
    /// Native cold continuation: call the next handler only when the returned
    /// stream is polled, then flatten its single value or native value stream.
    pub fn defer(handler: CallHandler) -> Self {
        use futures_util::StreamExt;
        Self::from_factory(move || {
            let handler = handler.clone();
            futures_util::stream::once(async move {
                let value = super::rethrow::invoke_callback(|| handler()).await??;
                if let Some(stream) = value.downcast_ref::<NativeResultStream>() {
                    stream.takeStream()
                } else {
                    Ok(Box::pin(futures_util::stream::iter([Ok(value)])) as NativeValueStream)
                }
            })
            .flat_map(|result| match result {
                Ok(stream) => stream,
                Err(error) => {
                    Box::pin(futures_util::stream::iter([Err(error)])) as NativeValueStream
                }
            })
        })
    }
    pub fn fromValues<I: IntoIterator<Item = Instance>>(values: I) -> Self
    where
        I::IntoIter: Send + 'static,
    {
        Self::new(futures_util::stream::iter(values.into_iter().map(Ok)))
    }
    pub fn takeStream(&self) -> Result<NativeValueStream, String> {
        let mut source = self.source.lock().unwrap();
        let stream = match source.as_ref() {
            Some(NativeStreamSource::Cold(factory)) => {
                let factory = factory.clone();
                drop(source);
                factory()
            }
            Some(NativeStreamSource::Owned(_)) => {
                let Some(NativeStreamSource::Owned(stream)) = source.take() else {
                    unreachable!("source is exclusively locked");
                };
                stream
            }
            None => return Err("result stream has already been consumed".into()),
        };
        Ok(Box::pin(TerminalResultStream(Some(stream))))
    }
    pub fn discard(&self) {
        let source = self.source.lock().unwrap().take();
        drop(source);
    }
    pub fn cancelUnstarted(&self) {
        // A cold factory has not subscribed yet. Cancelling one response
        // must not consume other independent subscriptions.
        let mut guard = self.source.lock().unwrap();
        if matches!(&*guard, Some(NativeStreamSource::Cold(_))) { return; }
        let source = guard.take();
        drop(guard);
        drop(source);
    }
    #[doc(hidden)]
    pub fn with_lease(&self, lease: impl Send + Sync + 'static) -> Result<Self, String> {
        let source = self.source.lock().unwrap().take();
        match source {
            Some(NativeStreamSource::Owned(stream)) => Ok(Self::new(LeasedValueStream {
                stream,
                lease: Some(Box::new(lease)),
            })),
            Some(NativeStreamSource::Cold(factory)) => {
                let lease = Arc::new(lease);
                Ok(Self::from_factory(move || LeasedValueStream {
                    stream: factory(),
                    lease: Some(Box::new(lease.clone())),
                }))
            }
            None => Err("result stream has already been consumed".into()),
        }
    }
    /// Observe values before interceptor mapping without starting a cold
    /// producer or turning repeatable subscriptions into a single-use stream.
    pub fn tap(&self, observe: impl Fn(&Instance) + Send + Sync + 'static) -> Result<Self, String> {
        use futures_util::StreamExt;
        let observe = Arc::new(observe);
        let wrap = move |stream: NativeValueStream| {
            let observe = observe.clone();
            stream.inspect(move |result| {
                if let Ok(value) = result { observe(value); }
            })
        };
        let mut source = self.source.lock().unwrap();
        if let Some(NativeStreamSource::Cold(factory)) = source.as_ref() {
            let factory = factory.clone();
            return Ok(Self::from_factory(move || wrap(factory())));
        }
        match source.take() {
            Some(NativeStreamSource::Owned(stream)) => Ok(Self::new(wrap(stream))),
            _ => Err("result stream has already been consumed".into()),
        }
    }
    pub fn mapValues(
        &self,
        map: impl FnMut(Instance) -> Result<Instance, String> + Send + 'static,
    ) -> Result<Self, String> {
        use futures_util::StreamExt;
        let mut map = map;
        Ok(Self::new(
            self.takeStream()?
                .map(move |value| value.and_then(&mut map)),
        ))
    }
    /// Recover a failed value stream using an application-provided fallback.
    /// Recovery runs once, terminates the failed source, and flattens the replacement.
    pub fn recover(
        &self,
        recover: impl FnOnce(String) -> Result<NativeResultStream, String> + Send + 'static,
    ) -> Result<Self, String> {
        use futures_util::StreamExt;
        let source = self.takeStream()?;
        let state = (Some(source), Some(recover));
        Ok(Self::new(futures_util::stream::unfold(
            state,
            |(source, mut recover)| async move {
                let mut source = source?;
                match source.next().await? {
                    Ok(value) => Some((Ok(value), (Some(source), recover))),
                    Err(error) => {
                        drop(source);
                        if let Some(recover) = recover.take() {
                            match recover(error).and_then(|replacement| replacement.takeStream()) {
                                Ok(mut replacement) => {
                                    let first = replacement.next().await?;
                                    Some((first, (Some(replacement), None)))
                                }
                                Err(error) => Some((Err(error), (None, None))),
                            }
                        } else {
                            Some((Err(error), (None, None)))
                        }
                    }
                }
            },
        )))
    }
    pub async fn lastValue(&self) -> Result<Instance, String> {
        use futures_util::StreamExt;
        let mut stream = self.takeStream()?;
        let mut last = None;
        loop {
            let source = &mut stream;
            let next = super::rethrow::invoke_callback(move || source.next()).await?;
            let Some(value) = next else {
                break;
            };
            let value = value?;
            // A typed handler failure is terminal just like an error item.
            if value.is::<RouteFailure>() {
                return Ok(value);
            }
            last = Some(value);
        }
        last.ok_or_else(|| "result stream completed without emitting a value".into())
    }
}
