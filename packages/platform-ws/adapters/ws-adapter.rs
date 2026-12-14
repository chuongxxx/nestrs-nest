use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, StatusCode, body::Incoming, header::ORIGIN};
use hyper_util::rt::TokioIo;
use nest_core::{
    AbstractHttpAdapter, ApplicationConfig, NativeWebSocketAdapter, NestApplicationContext,
    adapters::{
        StreamFuture,
        http_server::WireBody,
        http_services::{HttpService, HttpServiceMount},
    },
};
use nest_websockets::{
    BaseWsExceptionFilter, GatewayClient, GatewayReply, WebSocketsController, WsException,
    WsResponse,
};
use serde_json::Value;
use std::{
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::server::create_response,
        protocol::{Role, WebSocketConfig},
    },
};

#[derive(Clone, Debug)]
pub struct WsAdapterOptions {
    pub path: String,
    pub allowedOrigins: Option<Vec<String>>,
    pub maxConnections: usize,
    pub maxConcurrentMessages: usize,
    pub maxMessageBytes: usize,
    pub outboundQueue: usize,
    pub shutdownTimeout: Duration,
}
impl Default for WsAdapterOptions {
    fn default() -> Self {
        Self {
            path: "/ws".into(),
            allowedOrigins: None,
            maxConnections: 1024,
            maxConcurrentMessages: nest_websockets::internal::DEFAULT_MAX_CONCURRENT_MESSAGES,
            maxMessageBytes: 1024 * 1024,
            outboundQueue: 32,
            shutdownTimeout: Duration::from_secs(5),
        }
    }
}

pub type WsMessageParser = Arc<dyn Fn(&[u8]) -> Option<WsResponse> + Send + Sync>;
type SharedParser = Arc<std::sync::RwLock<Option<WsMessageParser>>>;
pub fn defaultMessageParser(frame: &[u8]) -> Option<WsResponse> {
    serde_json::from_slice(frame).ok()
}
fn parse_frame(parser: &SharedParser, frame: &[u8]) -> Option<WsResponse> {
    let custom = parser.read().unwrap().clone();
    match custom {
        None => defaultMessageParser(frame),
        Some(parse) => std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| parse(frame)))
            .unwrap_or_else(|_| {
                eprintln!("[WsAdapter] message parser panicked");
                None
            }),
    }
}
struct State {
    parser: SharedParser,
    accepting: bool,
    config: Weak<ApplicationConfig>,
    mount: Option<HttpServiceMount>,
    shutdown: watch::Sender<bool>,
    connections: JoinSet<()>,
}
impl Default for State {
    fn default() -> Self {
        Self {
            parser: Default::default(),
            accepting: false,
            config: Weak::new(),
            mount: None,
            shutdown: watch::channel(false).0,
            connections: JoinSet::new(),
        }
    }
}
#[derive(Clone)]
pub struct WsAdapter {
    listeners: std::collections::BTreeMap<u16, nest_websockets::ListenerOptions>,
    children: Arc<Mutex<Vec<(nest_websockets::DedicatedListener, Self)>>>,
    gateway: Arc<WebSocketsController>,
    options: WsAdapterOptions,
    state: Arc<Mutex<State>>,
    ids: Arc<AtomicU64>,
}
impl WsAdapter {
    fn attach(&self, config: &Arc<ApplicationConfig>) -> Result<HttpService, String> {
        let mut state = self.state.lock().unwrap();
        if self.gateway.getNamespaces().iter().any(|n| n != "/") {
            Err("WsAdapter does not support namespaces. Use platform-socket.io for named namespaces.".into())
        } else if self.options.maxConnections == 0
            || self.options.maxConcurrentMessages == 0
            || self.options.maxMessageBytes == 0
            || self.options.outboundQueue == 0
        {
            Err("WebSocket connection, message and queue limits must be positive".into())
        } else if state.mount.is_some() {
            if state.config.ptr_eq(&Arc::downgrade(&config)) {
                Err("Concurrent WS registration".into())
            } else {
                Err("WebSocket adapter is attached to another application".into())
            }
        } else {
            let runtime = Arc::downgrade(&self.state);
            let (gateway, options, ids) =
                (self.gateway.clone(), self.options.clone(), self.ids.clone());
            let service: HttpService = Arc::new(move |request| {
                let (runtime, gateway, options, ids) = (
                    runtime.clone(),
                    gateway.clone(),
                    options.clone(),
                    ids.clone(),
                );
                Box::pin(async move { upgrade(request, runtime, gateway, options, ids) })
            });
            config
                .mountHttpService(&self.options.path, service.clone())
                .map(|mount| {
                    state.shutdown = watch::channel(false).0;
                    state.config = Arc::downgrade(&config);
                    state.mount = Some(mount);
                    service
                })
        }
    }

    pub fn setMessageParser(&self, parser: Option<WsMessageParser>) {
        let current = self.state.lock().unwrap().parser.clone();
        let previous = std::mem::replace(&mut *current.write().unwrap(), parser);
        drop(previous);
    }
    pub fn withListener(mut self, port: u16, options: nest_websockets::ListenerOptions) -> Self {
        self.listeners.insert(port, options);
        self
    }
    pub fn new(gateway: Arc<WebSocketsController>, options: WsAdapterOptions) -> Self {
        Self {
            listeners: Default::default(),
            children: Default::default(),
            gateway,
            options,
            state: Arc::new(Mutex::new(State::default())),
            ids: Arc::new(AtomicU64::new(1)),
        }
    }
}
impl nest_websockets::AbstractWsAdapter for WsAdapter {
    fn controller(&self) -> &Arc<WebSocketsController> {
        &self.gateway
    }
}
impl NativeWebSocketAdapter for WsAdapter {
    fn rejectClients(&self) -> Result<(), String> {
        for (_, child) in self.children.lock().unwrap().iter() {
            child.rejectClients()?;
        }
        self.state.lock().unwrap().accepting = false;
        Ok(())
    }
    fn register(
        &self,
        app: NestApplicationContext,
        config: Arc<ApplicationConfig>,
        _: Arc<dyn AbstractHttpAdapter>,
    ) -> StreamFuture {
        {
            let state = self.state.lock().unwrap();
            if state.mount.is_some() {
                let same = state.config.ptr_eq(&Arc::downgrade(&config));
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
            let groups = adapter.gateway.discoverListeners(&app)?;
            let mut children = Vec::new();
            for (port, controller) in groups {
                let mut options = adapter.listeners.get(&port).cloned().unwrap_or_default();
                if let Some(host) = controller.listenerHost() {
                    if !options.host.is_empty() && options.host != host {
                        return Err(format!("Conflicting listener host on {port}"));
                    }
                    options.host = host.to_owned();
                }
                let child = Self::new(controller, adapter.options.clone());
                child
                    .setMessageParser(adapter.state.lock().unwrap().parser.read().unwrap().clone());
                let service = child.attach(&Arc::new(ApplicationConfig::new(None)))?;
                let listener = nest_websockets::DedicatedListener::bindWithOptions(
                    port,
                    &adapter.options.path,
                    service,
                    adapter.options.maxConnections,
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
                    .map(|(_, child)| child.gateway.clone())
                    .collect();
                for child in list {
                    child.afterInit().await?;
                }
                adapter.gateway.afterInit().await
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
        self.state.lock().unwrap().accepting = true;
        Ok(())
    }
    fn close(&self) -> StreamFuture {
        let children = std::mem::take(&mut *self.children.lock().unwrap());
        let adapter = self.clone();
        Box::pin(async move {
            for (listener, child) in children {
                listener.close().await;
                child.close().await?;
            }
            let (mount, mut connections) = {
                let mut state = adapter.state.lock().unwrap();
                state.accepting = false;
                state.shutdown.send_replace(true);
                (state.mount.take(), std::mem::take(&mut state.connections))
            };
            drop(mount);
            if tokio::time::timeout(adapter.options.shutdownTimeout, async {
                while connections.join_next().await.is_some() {}
            })
            .await
            .is_err()
            {
                connections.shutdown().await;
            }
            Ok(())
        })
    }
}

fn upgrade(
    mut request: Request<Incoming>,
    runtime: Weak<Mutex<State>>,
    gateway: Arc<WebSocketsController>,
    options: WsAdapterOptions,
    ids: Arc<AtomicU64>,
) -> Response<WireBody> {
    if let Some(allowed) = &options.allowedOrigins {
        let originHeaders = request.headers().get_all(ORIGIN);
        let mut origins = originHeaders.iter();
        let origin = origins.next().and_then(|origin| origin.to_str().ok());
        if origins.next().is_some()
            || !origin.is_some_and(|origin| allowed.iter().any(|allowed| allowed == origin))
        {
            return emptyResponse(StatusCode::FORBIDDEN);
        }
    }
    let mut handshake = Request::new(());
    *handshake.method_mut() = request.method().clone();
    *handshake.headers_mut() = request.headers().clone();
    *handshake.version_mut() = request.version();
    *handshake.uri_mut() = request.uri().clone();
    let Ok(response) = create_response(&handshake) else {
        return emptyResponse(StatusCode::BAD_REQUEST);
    };
    let Some(runtime) = runtime.upgrade() else {
        return emptyResponse(StatusCode::SERVICE_UNAVAILABLE);
    };
    let mut state = runtime.lock().unwrap();
    while state.connections.try_join_next().is_some() {}
    if !state.accepting || state.connections.len() >= options.maxConnections {
        return emptyResponse(StatusCode::SERVICE_UNAVAILABLE);
    }
    let upgraded = hyper::upgrade::on(&mut request);
    let parser = state.parser.clone();
    let mut shutdown = state.shutdown.subscribe();
    state.connections.spawn(async move {
        if *shutdown.borrow() {
            return;
        }
        let socket = tokio::select! {
            biased;
            _ = shutdown.changed() => return,
            result = upgraded => match result { Ok(socket) => socket, Err(_) => return },
        };
        let config = WebSocketConfig::default()
            .max_message_size(Some(options.maxMessageBytes))
            .max_frame_size(Some(options.maxMessageBytes));
        let websocket =
            WebSocketStream::from_raw_socket(TokioIo::new(socket), Role::Server, Some(config))
                .await;
        let id = ids.fetch_add(1, Ordering::Relaxed).to_string();
        serveSocket(
            websocket,
            gateway,
            id,
            options.outboundQueue,
            options.maxConcurrentMessages,
            parser,
            shutdown,
        )
        .await;
    });
    drop(state);
    response.map(|()| emptyBody())
}

async fn serveSocket(
    websocket: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
    gateway: Arc<WebSocketsController>,
    id: String,
    capacity: usize,
    concurrency: usize,
    parser: SharedParser,
    mut shutdown: watch::Receiver<bool>,
) {
    let (sender, mut receiver) = mpsc::channel::<Value>(capacity);
    let client = GatewayClient::new(id, "/".into(), {
        let sender = sender.clone();
        move |event| {
            let sender = sender.clone();
            async move {
                sender
                    .send(serde_json::to_value(event).map_err(|_| WsException::internal())?)
                    .await
                    .map_err(|_| WsException::new("WebSocket connection is closed"))
            }
        }
    });
    let (mut sink, mut source) = websocket.split();
    if !*shutdown.borrow() {
        let mut jobs = nest_websockets::merge_map_bounded::MergeMapBounded::new(concurrency);
        let read = async {
            if gateway.handleConnection(client.clone()).await.is_err() {
                return;
            }
            loop {
                let Some(Ok(message)) =
                    crate::merge_map_bounded::next(&mut jobs, &mut source).await
                else {
                    break;
                };
                let event = match message {
                    Message::Text(text) => parse_frame(&parser, text.as_bytes()),
                    Message::Binary(bytes) => parse_frame(&parser, &bytes),
                    Message::Close(_) => break,
                    _ => continue,
                };
                let Some(event) = event else {
                    continue;
                };
                if !gateway.hasHandler(client.namespace(), &event.event) {
                    continue;
                }
                let (gateway, client, sender) = (gateway.clone(), client.clone(), sender.clone());
                jobs.spawn(async move {
                    let exceptions = BaseWsExceptionFilter::default();
                    let response = gateway
                        .handleMessage(&event.event, event.data.clone(), client.clone())
                        .await;
                    let value = match response {
                        Ok(GatewayReply::None | GatewayReply::Value(Value::Null)) => return,
                        Ok(GatewayReply::Value(value)) => value,
                        Ok(GatewayReply::Event(event)) => {
                            serde_json::to_value(event).unwrap_or(Value::Null)
                        }
                        Err(error) => {
                            let _ = exceptions
                                .catch(&client, &error, Some((&event.event, &event.data)))
                                .await;
                            return;
                        }
                    };
                    let _ = sender.send(value).await;
                })
                .await;
            }
        };
        let write = async {
            while let Some(value) = receiver.recv().await {
                if sink
                    .send(Message::Text(value.to_string().into()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        };
        tokio::select! {
            biased;
            _ = shutdown.changed() => {},
            _ = read => {},
            _ = write => {},
        }
        jobs.shutdown().await;
    }
    // A disconnect hook can emit to another client, but cannot enqueue to its own closed socket.
    receiver.close();
    drop(receiver);
    let _ = tokio::time::timeout(Duration::from_secs(1), sink.close()).await;
    gateway.handleDisconnect(client).await;
}

fn emptyBody() -> WireBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed_unsync()
}
fn emptyResponse(status: StatusCode) -> Response<WireBody> {
    let mut response = Response::new(emptyBody());
    *response.status_mut() = status;
    response
}
