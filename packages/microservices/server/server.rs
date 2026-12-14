use crate::{ReadPacket, RpcContext, RpcException, transformPatternToRoute};
use futures_util::{Stream, StreamExt};
use nest_core::{
    HttpError, NativeResultStream, RouteFailure, helpers::external_proxy::ExternalCallback,
    helpers::json_value::to_json, injector::instance_wrapper::Instance,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, RwLock},
};

pub type RpcStream = Pin<Box<dyn Stream<Item = Result<Value, RpcException>> + Send + 'static>>;
pub use crate::interfaces::message_handler::MessageHandler;
pub enum RpcResult {
    Value(Value),
    Stream(RpcStream),
    Empty,
}
impl RpcResult {
    pub fn intoStream(self) -> RpcStream {
        match self {
            Self::Value(value) => Box::pin(futures_util::stream::iter([Ok(value)])),
            Self::Stream(stream) => stream,
            Self::Empty => Box::pin(futures_util::stream::empty()),
        }
    }
}
#[derive(Clone, Default)]
struct Handlers {
    message: Option<MessageHandler>,
    events: Vec<MessageHandler>,
}
#[derive(Default)]
pub struct Server {
    handlers: RwLock<HashMap<String, Handlers>>,
    base: Option<Arc<Server>>,
    regex_handlers: RwLock<Vec<(crate::MsPatternMatch, MessageHandler)>>,
    entries: RwLock<Vec<crate::MicroserviceEntrypointMetadata>>,
    pub exceptions: Arc<crate::RpcExceptionsHandler>,
}
impl Server {
    pub(crate) fn forListener(self: &Arc<Self>) -> Self {
        Self {
            base: Some(self.clone()),
            exceptions: self.exceptions.clone(),
            ..Default::default()
        }
    }
    fn exact(&self, pattern: &str) -> Option<Handlers> {
        let discovered = self.handlers.read().unwrap().get(pattern).cloned();
        let base = self.base.as_ref().and_then(|s| s.exact(pattern));
        match (base, discovered) {
            (Some(mut existing), Some(next)) if next.message.is_none() => {
                existing.events.extend(next.events);
                Some(existing)
            }
            (base, next) => next.or(base),
        }
    }
    #[cfg(any(
        feature = "redis",
        feature = "nats",
        feature = "mqtt",
        feature = "kafka"
    ))]
    pub(crate) fn patterns(&self) -> Vec<String> {
        let mut all = self.base.as_ref().map(|s| s.patterns()).unwrap_or_default();
        all.extend(self.handlers.read().unwrap().keys().cloned());
        all.sort();
        all.dedup();
        all
    }
    pub fn addScopedHandler<T, F, Fut>(
        &self,
        pattern: impl Into<Value>,
        isEventHandler: bool,
        binding: crate::RpcContextCreator<T>,
        handler: F,
    ) where
        T: Send + Sync + 'static,
        F: Fn(Arc<T>, Value, RpcContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, RpcException>> + Send + 'static,
    {
        let mut binding = binding;
        if binding.metadata().parameters.is_empty() {
            binding
                .metadata()
                .parameters
                .insert(0, crate::params_factory::RpcParamsFactory::payload());
        }
        let binding = Arc::new(binding);
        let handler = Arc::new(handler);
        let pattern = pattern.into();
        self.addHandler(pattern.clone(), isEventHandler, move |data, context| {
            let request =
                crate::RequestContextHost::create(pattern.clone(), data.clone(), context.clone());
            let binding = binding.clone();
            let handler = handler.clone();
            async move {
                let id = binding
                    .getContextId(request)
                    .map_err(|_| RpcException::internal())?;
                let original_context = context.clone();
                let callback = binding
                    .create(&id, move |host| {
                        Arc::new(move |args| {
                            let host = host.clone();
                            let handler = handler.clone();
                            let original_context = original_context.clone();
                            Box::pin(async move {
                                let data = args
                                    .first()
                                    .and_then(|v| v.downcast_ref::<Value>())
                                    .cloned()
                                    .ok_or("missing RPC payload")?;
                                let context = args
                                    .get(1)
                                    .and_then(|v| v.downcast_ref::<RpcContext>())
                                    .cloned()
                                    .unwrap_or(original_context);
                                match handler(host, data, context).await {
                                    Ok(value) => Ok(Arc::new(value) as Instance),
                                    Err(error) => Ok(Arc::new(RouteFailure(
                                        HttpError::new(500, "RPC error").withCause(error),
                                    ))
                                        as Instance),
                                }
                            })
                        })
                    })
                    .await
                    .map_err(|_| RpcException::internal())?;
                let reply = callback(vec![Arc::new(data), Arc::new(context)])
                    .await
                    .map_err(externalError)?;
                responseValue(reply).map(RpcResult::Value)
            }
        })
    }
    pub fn addHandler<F, Fut>(&self, pattern: impl Into<Value>, isEventHandler: bool, callback: F)
    where
        F: Fn(Value, RpcContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<RpcResult, RpcException>> + Send + 'static,
    {
        let handler: MessageHandler =
            Arc::new(move |value, context| Box::pin(callback(value, context)));
        let pattern = transformPatternToRoute(&pattern.into());
        let old = {
            let mut handlers = self.handlers.write().unwrap();
            let entry = handlers.entry(pattern).or_default();
            if isEventHandler {
                entry.events.push(handler);
                None
            } else {
                let previous = std::mem::replace(
                    entry,
                    Handlers {
                        message: Some(handler),
                        events: Vec::new(),
                    },
                );
                Some(previous)
            }
        };
        drop(old);
    }
    pub fn addExternalHandler(
        &self,
        pattern: impl Into<Value>,
        isEventHandler: bool,
        callback: ExternalCallback,
    ) {
        self.addHandler(pattern, isEventHandler, move |data, context| {
            let callback = callback.clone();
            async move {
                let args: Vec<Instance> = vec![Arc::new(data), Arc::new(context)];
                let result = callback(args).await.map_err(externalError)?;
                if let Some(stream) = result.downcast_ref::<NativeResultStream>() {
                    let stream = stream.takeStream().map_err(|_| RpcException::internal())?;
                    return Ok(RpcResult::Stream(Box::pin(stream.map(|value| {
                        value
                            .map_err(|_| RpcException::internal())
                            .and_then(responseValue)
                    }))));
                }
                responseValue(result).map(RpcResult::Value)
            }
        });
    }
    pub fn getRouteFromPattern(pattern: &str) -> String {
        let trimmed = pattern.trim_start();
        let candidate = matches!(
            trimmed.as_bytes().first(),
            Some(b'{' | b'[' | b'"' | b'-' | b'0'..=b'9')
        ) || matches!(trimmed.trim_end(), "true" | "false" | "null");
        if candidate && pattern.encode_utf16().nth(1024 * 1024).is_none() {
            if let Ok(v) = serde_json::from_str::<Value>(pattern) {
                return transformPatternToRoute(&v);
            }
        }
        pattern.to_owned()
    }
    pub fn getPatternAsString(pattern: &Value) -> String {
        if let Some(s) = pattern.as_str() {
            return s.to_owned();
        }
        if crate::exceedsPatternLimits(pattern) {
            return transformPatternToRoute(pattern);
        }
        pattern.to_string()
    }
    pub fn registerEntrypoint(&self, entry: crate::MicroserviceEntrypointMetadata) {
        self.entries.write().unwrap().push(entry)
    }
    pub fn getEntrypoints(&self) -> Vec<crate::MicroserviceEntrypointMetadata> {
        self.entries.read().unwrap().clone()
    }
    pub fn addRegexHandler(&self, re: crate::MsPatternMatch, handler: MessageHandler) {
        self.regex_handlers.write().unwrap().push((re, handler))
    }
    fn lookup(&self, pattern: &str) -> Option<Handlers> {
        if let Some(h) = self.exact(pattern) {
            return Some(h);
        }
        let route = Self::getRouteFromPattern(pattern);
        self.exact(&route)
            .or_else(|| {
                self.regex_handlers
                    .read()
                    .unwrap()
                    .iter()
                    .find(|(re, _)| re.is_match(pattern))
                    .map(|(_, handler)| Handlers {
                        message: Some(handler.clone()),
                        events: vec![],
                    })
            })
            .or_else(|| self.base.as_ref()?.lookup(pattern))
    }
    pub fn getHandlerByPattern(&self, pattern: &str) -> Option<MessageHandler> {
        let handlers = self.lookup(pattern)?;
        handlers
            .message
            .or_else(|| handlers.events.into_iter().next())
    }
    pub async fn handleMessage(
        &self,
        message: ReadPacket,
        scope: RpcContext,
    ) -> Result<RpcResult, RpcException> {
        let handler = self.getHandlerByPattern(&scope.pattern);
        match handler {
            Some(handler) => handler(message.data, scope).await,
            None => Err(RpcException::new(crate::constants::NO_MESSAGE_HANDLER)),
        }
    }
    pub async fn handleEvent(
        &self,
        event: ReadPacket,
        scope: RpcContext,
    ) -> Result<(), RpcException> {
        let chain = self.lookup(&scope.pattern).unwrap_or_default();
        let handlers = chain.message.into_iter().chain(chain.events);
        for handler in handlers {
            let result = handler(event.data.clone(), scope.clone()).await?;
            let mut stream = result.intoStream();
            while let Some(result) = stream.next().await {
                result?;
            }
        }
        Ok(())
    }
}
fn responseValue(value: Instance) -> Result<Value, RpcException> {
    if let Some(error) = value.downcast_ref::<RouteFailure>() {
        return Err(externalError(error.0.clone()));
    }
    if let Some(value) = value.downcast_ref::<String>() {
        return Ok(Value::String(value.clone()));
    }
    if let Some(value) = value.downcast_ref::<Value>() {
        return Ok(value.clone());
    }
    if let Some(value) = value.downcast_ref::<nest_common::HttpValue>() {
        return to_json(value).map_err(|_| RpcException::internal());
    }
    Err(RpcException::internal())
}
fn externalError(error: HttpError) -> RpcException {
    error
        .typedCause::<RpcException>()
        .cloned()
        .unwrap_or_else(RpcException::internal)
}
