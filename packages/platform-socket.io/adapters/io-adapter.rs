use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    Response, StatusCode,
    header::{AUTHORIZATION, ORIGIN},
};
use nest_core::{
    AbstractHttpAdapter, ApplicationConfig, NativeWebSocketAdapter, NestApplicationContext,
    adapters::{
        StreamFuture,
        http_services::{HttpService, HttpServiceMount},
    },
};
use nest_websockets::{
    BaseWsExceptionFilter, GatewayClient, GatewayReply, GatewayRoomAction, WebSocketsController,
    WsException,
};
use serde_json::Value;
use socketioxide::{
    SocketIo,
    extract::{AckSender, SocketRef, TryData},
    handler::ConnectHandler,
};
use std::{
    any::Any,
    collections::BTreeMap,
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{mpsc, watch};
use tower_service::Service;

#[derive(Clone, Debug)]
pub struct IoAdapterOptions {
    pub path: String,
    pub allowedOrigins: Option<Vec<String>>,
    pub maxPayloadBytes: u64,
    pub maxBufferSize: usize,
    pub maxConcurrentMessages: usize,
}
impl Default for IoAdapterOptions {
    fn default() -> Self {
        Self {
            path: "/socket.io".into(),
            allowedOrigins: None,
            maxPayloadBytes: 1024 * 1024,
            maxBufferSize: 128,
            maxConcurrentMessages: nest_websockets::internal::DEFAULT_MAX_CONCURRENT_MESSAGES,
        }
    }
}

type Principal = Arc<dyn Any + Send + Sync>;
#[derive(Clone)]
struct VerifiedPrincipal(Principal);
type Verify =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Option<Principal>> + Send>> + Send + Sync>;

fn authorization(socket: &SocketRef, auth: Option<Value>) -> Result<String, &'static str> {
    let token = match auth
        .as_ref()
        .and_then(|auth| auth.get("token"))
        .filter(|token| !token.is_null())
    {
        Some(token) => token.as_str(),
        None => socket
            .req_parts()
            .headers
            .get(AUTHORIZATION)
            .and_then(|header| header.to_str().ok()),
    };
    let token = token
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .ok_or("Authentication token is missing")?;
    if token
        .split_whitespace()
        .next()
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("Bearer"))
    {
        Ok(token.to_owned())
    } else {
        Ok(format!("Bearer {token}"))
    }
}

struct Attachment {
    io: SocketIo,
    config: Weak<ApplicationConfig>,
    shutdown: watch::Sender<bool>,
    _mount: HttpServiceMount,
}

#[derive(Clone)]
pub struct IoAdapter {
    listeners: std::collections::BTreeMap<u16, nest_websockets::ListenerOptions>,
    children: Arc<Mutex<Vec<(nest_websockets::DedicatedListener, Self)>>>,
    gateways: Arc<WebSocketsController>,
    options: IoAdapterOptions,
    auth: BTreeMap<String, Verify>,
    accepting: Arc<AtomicBool>,
    attachment: Arc<Mutex<Option<Attachment>>>,
}
impl IoAdapter {
    pub fn withListener(mut self, port: u16, options: nest_websockets::ListenerOptions) -> Self {
        self.listeners.insert(port, options);
        self
    }
    pub fn new(gateways: Arc<WebSocketsController>, options: IoAdapterOptions) -> Self {
        Self {
            listeners: Default::default(),
            children: Default::default(),
            gateways,
            options,
            auth: BTreeMap::new(),
            accepting: Arc::new(AtomicBool::new(false)),
            attachment: Arc::new(Mutex::new(None)),
        }
    }
    /// Optionally apply a server-side verifier before a Socket.IO namespace accepts a client.
    /// The verifier receives a Bearer authorization value and returns only a typed principal.
    /// Neither the raw credentials nor verifier-specific errors are stored on the gateway client.
    pub fn withNamespaceAuth<P, F, Fut>(mut self, namespace: impl Into<String>, verify: F) -> Self
    where
        P: Any + Send + Sync,
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<P>> + Send + 'static,
    {
        self.auth.insert(
            namespace.into(),
            Arc::new(move |credential| {
                let verification = verify(credential);
                Box::pin(async move {
                    verification
                        .await
                        .map(|principal| Arc::new(principal) as Principal)
                })
            }),
        );
        self
    }

    pub fn getServer(&self) -> Option<SocketIo> {
        self.attachment
            .lock()
            .unwrap()
            .as_ref()
            .map(|attachment| attachment.io.clone())
    }
    fn attach(&self, config: &Arc<ApplicationConfig>) -> Result<HttpService, String> {
        if self.options.maxPayloadBytes == 0
            || self.options.maxBufferSize == 0
            || self.options.maxConcurrentMessages == 0
            || self.options.maxBufferSize > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err("invalid Socket.IO payload or buffer limit".into());
        }
        let mut attachment = self.attachment.lock().unwrap();
        if let Some(existing) = attachment.as_ref() {
            return if existing.config.ptr_eq(&Arc::downgrade(config)) {
                Err("Concurrent Socket.IO registration".into())
            } else {
                Err("Socket.IO adapter is attached to another application".into())
            };
        }
        let (service, io) = SocketIo::builder()
            .req_path(self.options.path.trim_end_matches('/').to_owned())
            .max_payload(self.options.maxPayloadBytes)
            .max_buffer_size(self.options.maxBufferSize)
            .build_svc();
        let namespaces = self.gateways.getNamespaces();
        for namespace in namespaces {
            let gateways = self.gateways.clone();
            let accepting = self.accepting.clone();
            let attachment = Arc::downgrade(&self.attachment);
            let capacity = self.options.maxBufferSize;
            let concurrency = self.options.maxConcurrentMessages;
            let gate = self.auth.get(&namespace).cloned();
            let gate_accepting = accepting.clone();
            let attach = move |socket: SocketRef| {
                if accepting.load(Ordering::Acquire) {
                    attachSocket(
                        socket,
                        gateways.clone(),
                        attachment.clone(),
                        capacity,
                        concurrency,
                    );
                } else {
                    let _ = socket.disconnect();
                }
            };
            if let Some(gate) = gate {
                io.ns(
                    namespace,
                    attach.with(
                        move |socket: SocketRef, TryData(auth): TryData<Option<Value>>| {
                            let gate = gate.clone();
                            let accepting = gate_accepting.clone();
                            async move {
                                if !accepting.load(Ordering::Acquire) {
                                    return Err("Socket.IO adapter is not accepting connections");
                                }
                                let raw =
                                    authorization(&socket, auth.map_err(|_| "Invalid token")?)?;
                                let principal = gate(raw).await.ok_or("Invalid token")?;
                                if !accepting.load(Ordering::Acquire) {
                                    return Err("Socket.IO adapter is not accepting connections");
                                }
                                socket.extensions.insert(VerifiedPrincipal(principal));
                                Ok(())
                            }
                        },
                    ),
                );
            } else {
                io.ns(namespace, attach);
            }
        }

        let origins = self.options.allowedOrigins.clone().map(Arc::new);
        let accepting = self.accepting.clone();
        let (shutdown, _) = watch::channel(false);
        let stop_polling = shutdown.clone();
        let service: HttpService = Arc::new(move |request| {
            let (mut service, origins, accepting) =
                (service.clone(), origins.clone(), accepting.clone());
            let mut stop_polling = stop_polling.subscribe();
            Box::pin(async move {
                let reject = |status| {
                    let mut response = Response::new(
                        Full::new(Bytes::new())
                            .map_err(|never| match never {})
                            .boxed_unsync(),
                    );
                    *response.status_mut() = status;
                    response
                };
                if !accepting.load(Ordering::Acquire) {
                    return reject(StatusCode::SERVICE_UNAVAILABLE);
                }
                if let Some(allowed) = origins {
                    let originHeaders = request.headers().get_all(ORIGIN);
                    let mut headers = originHeaders.iter();
                    let first = headers.next().and_then(|value| value.to_str().ok());
                    if headers.next().is_some()
                        || !first.is_some_and(|value| allowed.iter().any(|origin| origin == value))
                    {
                        return reject(StatusCode::FORBIDDEN);
                    }
                }
                let result = tokio::select! {
                    biased;
                    // Polls can outlive membership in a Socket.IO namespace.
                    _ = stop_polling.wait_for(|closed| *closed) => return reject(StatusCode::SERVICE_UNAVAILABLE),
                    result = service.call(request) => result,
                };
                match result {
                    Ok(response) => {
                        response.map(|body| body.map_err(io::Error::other).boxed_unsync())
                    }
                    Err(_) => reject(StatusCode::INTERNAL_SERVER_ERROR),
                }
            })
        });
        let mount = config.mountHttpService(&self.options.path, service.clone())?;
        *attachment = Some(Attachment {
            io,
            config: Arc::downgrade(config),
            shutdown,
            _mount: mount,
        });
        Ok(service)
    }
}

impl nest_websockets::AbstractWsAdapter for IoAdapter {
    fn controller(&self) -> &Arc<WebSocketsController> {
        &self.gateways
    }
}
impl NativeWebSocketAdapter for IoAdapter {
    fn rejectClients(&self) -> Result<(), String> {
        for (_, child) in self.children.lock().unwrap().iter() {
            child.rejectClients()?;
        }
        self.accepting.store(false, Ordering::Release);
        Ok(())
    }
    fn register(
        &self,
        app: NestApplicationContext,
        config: Arc<ApplicationConfig>,
        _: Arc<dyn AbstractHttpAdapter>,
    ) -> StreamFuture {
        {
            let state = self.attachment.lock().unwrap();
            if state.is_some() {
                let same = state
                    .as_ref()
                    .is_some_and(|attached| attached.config.ptr_eq(&Arc::downgrade(&config)));
                return Box::pin(async move {
                    if same {
                        Ok(())
                    } else {
                        Err("WebSocket adapter is attached to another application".into())
                    }
                });
            }
        }
        let adapter = self.clone();
        Box::pin(async move {
            let groups = adapter.gateways.discoverListeners(&app)?;
            let mut registered = adapter.gateways.getNamespaces();
            registered.extend(
                groups
                    .values()
                    .flat_map(|controller| controller.getNamespaces()),
            );
            if adapter.auth.keys().any(|name| !registered.contains(name)) {
                return Err(
                    "Socket.IO authentication configured for an unregistered namespace".into(),
                );
            }
            let mut children = Vec::new();
            for (port, controller) in groups {
                let mut options = adapter.listeners.get(&port).cloned().unwrap_or_default();
                if let Some(host) = controller.listenerHost() {
                    if !options.host.is_empty() && options.host != host {
                        return Err(format!("Conflicting listener host on {port}"));
                    }
                    options.host = host.to_owned();
                }
                let mut child = Self::new(controller, adapter.options.clone());
                child.auth = adapter.auth.clone();

                let service = child.attach(&Arc::new(ApplicationConfig::new(None)))?;
                let listener = nest_websockets::DedicatedListener::bindWithOptions(
                    port,
                    &adapter.options.path,
                    service,
                    adapter.options.maxBufferSize,
                    options,
                )
                .await?;
                children.push((listener, child));
            }
            adapter.attach(&config)?;
            *adapter.children.lock().unwrap() = children;
            let init = async {
                let list: Vec<_> = adapter
                    .children
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(_, child)| child.gateways.clone())
                    .collect();
                for child in list {
                    child.afterInit().await?;
                }
                adapter.gateways.afterInit().await
            }
            .await;
            if init.is_err() {
                let _ = adapter.close().await;
            }
            init
        })
    }
    fn acceptClients(&self) -> Result<(), String> {
        for (_, child) in self.children.lock().unwrap().iter() {
            child.acceptClients()?;
        }
        self.accepting.store(true, Ordering::Release);
        Ok(())
    }
    fn close(&self) -> StreamFuture {
        let children = std::mem::take(&mut *self.children.lock().unwrap());
        self.accepting.store(false, Ordering::Release);
        let attachment = self.attachment.lock().unwrap().take();
        Box::pin(async move {
            for (listener, child) in children {
                listener.close().await;
                child.close().await?;
            }
            if let Some(attachment) = attachment {
                attachment.shutdown.send_replace(true);
                attachment.io.close().await;
            }
            Ok(())
        })
    }
}

fn attachSocket(
    socket: SocketRef,
    controller: Arc<WebSocketsController>,
    attachment: Weak<Mutex<Option<Attachment>>>,
    capacity: usize,
    concurrency: usize,
) {
    let namespace = socket.ns().to_owned();
    let id = socket.id;
    let mut client = GatewayClient::new(id.to_string(), namespace.clone(), {
        let namespace = namespace.clone();
        let attachment = attachment.clone();
        move |event| {
            let (attachment, namespace) = (attachment.clone(), namespace.clone());
            async move {
                let io = attachment.upgrade().and_then(|current| {
                    current
                        .lock()
                        .unwrap()
                        .as_ref()
                        .map(|attached| attached.io.clone())
                });
                let socket = io
                    .and_then(|io| io.of(namespace))
                    .and_then(|namespace| namespace.get_socket(id))
                    .ok_or_else(|| WsException::new("Socket.IO connection is closed"))?;
                socket
                    .emit(&event.event, &event.data)
                    .map_err(|error| WsException::new(error.to_string()))
            }
        }
    });
    if let Some(VerifiedPrincipal(principal)) = socket.extensions.remove::<VerifiedPrincipal>() {
        client = client.withVerifiedPrincipal(principal);
    }
    let namespace_for_room = namespace.clone();
    client = client.withRoomHandler(move |action| {
        let (attachment, namespace) = (attachment.clone(), namespace_for_room.clone());
        async move {
            let io = attachment.upgrade().and_then(|current| {
                current
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|attached| attached.io.clone())
            });
            let namespace = io
                .and_then(|io| io.of(namespace))
                .ok_or_else(|| WsException::new("Socket.IO namespace is closed"))?;
            match action {
                GatewayRoomAction::Join(room) => namespace
                    .get_socket(id)
                    .ok_or_else(|| WsException::new("Socket.IO connection is closed"))?
                    .join(room),
                GatewayRoomAction::Leave(room) => namespace
                    .get_socket(id)
                    .ok_or_else(|| WsException::new("Socket.IO connection is closed"))?
                    .leave(room),
                GatewayRoomAction::Emit(room, event) => namespace
                    .to(room)
                    .emit(&event.event, &event.data)
                    .await
                    .map_err(|error| WsException::new(error.to_string()))?,
            }
            Ok(())
        }
    });
    let (sender, mut messages) = mpsc::channel::<(String, Value, AckSender)>(capacity);
    let (closed, mut disconnect) = watch::channel(false);
    for event in controller.getEvents(&namespace) {
        let (sender, name) = (sender.clone(), event.clone());
        socket.on(
            event,
            move |socket: SocketRef,
                  binary: crate::has_repeated_binary::BinaryCheck,
                  TryData(data): TryData<Value>,
                  ack: AckSender| {
                if binary.repeated {
                    let _ = socket.disconnect();
                    return;
                }
                let Ok(data) = data else {
                    let _ = socket.emit("exception", &"Invalid Socket.IO payload");
                    return;
                };
                crate::merge_map_bounded::enqueue(&sender, (name.clone(), data, ack), || {
                    let _ = socket.disconnect();
                });
            },
        );
    }
    drop(sender);
    socket.on_disconnect(move || {
        closed.send_replace(true);
    });
    tokio::spawn(async move {
        if socket.connected() {
            let mut jobs = nest_websockets::merge_map_bounded::MergeMapBounded::new(concurrency);
            let serve = async {
                let exceptions = BaseWsExceptionFilter::default();
                if let Err(error) = controller.handleConnection(client.clone()).await {
                    let exception = exceptions.handleError(&error, None);
                    let _ = socket.emit(&exception.event, &exception.data);
                    let _ = socket.clone().disconnect();
                    return;
                }
                loop {
                    let Some((event, data, ack)) =
                        crate::merge_map_bounded::next(&mut jobs, &mut messages).await
                    else {
                        break;
                    };
                    let (socket, controller, client) =
                        (socket.clone(), controller.clone(), client.clone());
                    jobs.spawn(async move {
                        let exceptions = BaseWsExceptionFilter::default();
                        let ack = nest_websockets::Ack::new(move |data| {
                            ack.send(&data).map_err(|e| WsException::new(e.to_string()))
                        });
                        match controller
                            .handleMessageWithAck(&event, data.clone(), client.clone(), ack.clone())
                            .await
                        {
                            Ok(GatewayReply::None | GatewayReply::Value(Value::Null)) => {}
                            Ok(GatewayReply::Value(value)) => {
                                if let Some(name) = value
                                    .get("event")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                {
                                    let _ = socket
                                        .emit(name, value.get("data").unwrap_or(&Value::Null));
                                } else {
                                    let _ = ack.send(value);
                                }
                            }
                            Ok(GatewayReply::Event(event)) => {
                                let _ = socket.emit(&event.event, &event.data);
                            }
                            Err(error) => {
                                let _ = exceptions
                                    .catch(&client, &error, Some((&event, &data)))
                                    .await;
                            }
                        }
                    })
                    .await;
                }
                jobs.drain().await;
            };
            tokio::select! {
                biased;
                _ = disconnect.changed() => {},
                _ = serve => {},
            }
            jobs.shutdown().await;
        }
        drop(messages);
        controller.handleDisconnect(client).await;
    });
}
