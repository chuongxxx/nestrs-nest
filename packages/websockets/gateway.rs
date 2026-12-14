use crate::{GatewayClient, GatewayContext, GatewayReply, WsException};
use nest_core::{
    helpers::{external_proxy::ExternalCallback, json_value::to_json},
    injector::instance_wrapper::Instance,
};
use serde_json::Value;
use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

type GatewayFuture = Pin<Box<dyn Future<Output = Result<GatewayReply, WsException>> + Send>>;
pub type HookFuture = Pin<Box<dyn Future<Output = Result<(), WsException>> + Send>>;
pub type GatewayHandler = Arc<dyn Fn(Value, GatewayContext) -> GatewayFuture + Send + Sync>;
pub type GatewayHook = Arc<dyn Fn(GatewayClient) -> HookFuture + Send + Sync>;

#[derive(Clone)]
pub struct Gateway {
    pub(crate) port: u16,
    pub(crate) host: Option<String>,
    pub(crate) namespace: String,
    pub(crate) handlers: BTreeMap<String, GatewayHandler>,
    pub(crate) init: Option<crate::OnGatewayInit>,
    pub(crate) connection: Option<crate::OnGatewayConnection>,
    pub(crate) disconnect: Option<crate::OnGatewayDisconnect>,
}
impl Gateway {
    pub fn new(namespace: impl Into<String>) -> Self {
        Self {
            port: 0,
            host: None,
            namespace: namespace.into(),
            handlers: BTreeMap::new(),
            init: None,
            connection: None,
            disconnect: None,
        }
    }
    pub fn withHost(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }
    pub fn fromMetadata(metadata: crate::GatewayMetadata) -> Self {
        Self {
            port: metadata.port,
            ..Self::new(metadata.namespace)
        }
    }
    pub fn lifecycle<T: crate::NestGateway>(self, host: Arc<T>) -> Self {
        let init = host.clone();
        let connection = host.clone();
        self.afterInit(move |s| init.clone().afterInit(s))
            .onConnection(move |c| connection.clone().handleConnection(c))
            .onDisconnect(move |c| host.clone().handleDisconnect(c))
    }
    pub fn subscribeMessage<F, Fut>(mut self, event: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Value, GatewayContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<GatewayReply, WsException>> + Send + 'static,
    {
        self.handlers.insert(
            event.into(),
            Arc::new(move |value, context| Box::pin(handler(value, context))),
        );
        self
    }
    pub fn subscribeScopedMessage<T, F, Fut>(
        self,
        event: impl Into<String>,
        binding: crate::WsContextCreator<T>,
        handler: F,
    ) -> Self
    where
        T: Send + Sync + 'static,
        F: Fn(Arc<T>, Value, GatewayContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<GatewayReply, WsException>> + Send + 'static,
    {
        let mut binding = binding;
        let defaults = [(
            crate::utils::argumentIndex(crate::WsParamtype::PAYLOAD),
            crate::params_factory::WsParamsFactory::payload(),
        )]
        .into_iter()
        .collect();
        let parameters = &mut binding.metadata().parameters;
        *parameters = crate::utils::getParamArgsMetadata(defaults, std::mem::take(parameters));
        let binding = Arc::new(binding);
        let handler = Arc::new(handler);
        self.subscribeMessage(event, move |data, context| {
            let binding = binding.clone();
            let handler = handler.clone();
            async move {
                let id = binding
                    .getContextId(&context.client)
                    .map_err(|_| WsException::internal())?;
                let inner = context.clone();
                let callback = binding
                    .create(&id, move |host| {
                        Arc::new(move |args| {
                            let host = host.clone();
                            let handler = handler.clone();
                            let context = inner.clone();
                            Box::pin(async move {
                                let data = args
                                    .get(1)
                                    .and_then(|v| v.downcast_ref::<Value>())
                                    .cloned()
                                    .ok_or("missing WS payload")?;
                                match handler(host, data, context).await {
                                    Ok(reply) => Ok(Arc::new(reply) as Instance),
                                    Err(error) => Ok(Arc::new(nest_core::RouteFailure(
                                        nest_core::HttpError::new(500, "WebSocket error")
                                            .withCause(error),
                                    ))
                                        as Instance),
                                }
                            })
                        })
                    })
                    .await
                    .map_err(|_| WsException::internal())?;
                let reply = callback(vec![
                    Arc::new(context.client),
                    Arc::new(data),
                    Arc::new(context.ack),
                    Arc::new(context.event),
                ])
                .await
                .map_err(|e| {
                    e.typedCause::<WsException>()
                        .cloned()
                        .unwrap_or_else(WsException::internal)
                })?;
                externalReply(reply)
            }
        })
    }
    pub fn subscribeExternalMessage(
        self,
        event: impl Into<String>,
        callback: ExternalCallback,
    ) -> Self {
        self.subscribeMessage(event, move |data, context| {
            let callback = callback.clone();
            async move {
                let result = callback(vec![
                    Arc::new(context.client),
                    Arc::new(data),
                    Arc::new(context.ack),
                    Arc::new(context.event),
                ])
                .await
                .map_err(|error| {
                    error
                        .typedCause::<WsException>()
                        .cloned()
                        .unwrap_or_else(WsException::internal)
                })?;
                externalReply(result)
            }
        })
    }
    pub fn afterInit<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(crate::WebSocketServer) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), WsException>> + Send + 'static,
    {
        self.init = Some(Arc::new(move |server| Box::pin(handler(server))));
        self
    }
    pub fn onConnection<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(GatewayClient) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), WsException>> + Send + 'static,
    {
        self.connection = Some(Arc::new(move |client| Box::pin(hook(client))));
        self
    }
    pub fn onDisconnect<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(GatewayClient) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), WsException>> + Send + 'static,
    {
        self.disconnect = Some(Arc::new(move |client| Box::pin(hook(client))));
        self
    }
}
fn externalReply(result: Instance) -> Result<GatewayReply, WsException> {
    if let Some(reply) = result.downcast_ref::<GatewayReply>() {
        return Ok(reply.clone());
    }
    if let Some(value) = result.downcast_ref::<String>() {
        return Ok(GatewayReply::Value(Value::String(value.clone())));
    }
    let value = if let Some(value) = result.downcast_ref::<Value>() {
        value.clone()
    } else if let Some(value) = result.downcast_ref::<nest_common::HttpValue>() {
        to_json(value).map_err(|_| WsException::internal())?
    } else {
        return Err(WsException::internal());
    };
    if value.is_null() {
        return Ok(GatewayReply::None);
    }
    if let Ok(event) = serde_json::from_value::<crate::WsResponse>(value.clone()) {
        Ok(GatewayReply::Event(event))
    } else {
        Ok(GatewayReply::Value(value))
    }
}
