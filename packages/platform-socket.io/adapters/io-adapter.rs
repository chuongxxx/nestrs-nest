use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Response, StatusCode, header::ORIGIN};
use nest_core::{
    AbstractHttpAdapter, ApplicationConfig, NativeWebSocketAdapter, NestApplicationContext,
    adapters::{
        StreamFuture,
        http_services::{HttpService, HttpServiceMount},
    },
};
use nest_websockets::{
    BaseWsExceptionFilter, GatewayClient, GatewayReply, WebSocketsController, WsException,
};
use serde_json::Value;
use socketioxide::{
    SocketIo,
    extract::{AckSender, SocketRef, TryData},
};
use std::{
    io,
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
            maxConcurrentMessages: 1000,
        }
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
    gateways: Arc<WebSocketsController>,
    options: IoAdapterOptions,
    accepting: Arc<AtomicBool>,
    attachment: Arc<Mutex<Option<Attachment>>>,
}
impl IoAdapter {
    pub fn new(gateways: Arc<WebSocketsController>, options: IoAdapterOptions) -> Self {
        Self {
            gateways,
            options,
            accepting: Arc::new(AtomicBool::new(false)),
            attachment: Arc::new(Mutex::new(None)),
        }
    }
    pub fn getServer(&self) -> Option<SocketIo> {
        self.attachment
            .lock()
            .unwrap()
            .as_ref()
            .map(|attachment| attachment.io.clone())
    }
    fn attach(&self, config: &Arc<ApplicationConfig>) -> Result<(), String> {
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
                Ok(())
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
            io.ns(namespace, move |socket: SocketRef| {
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
            });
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
        let mount = config.mountHttpService(&self.options.path, service)?;
        *attachment = Some(Attachment {
            io,
            config: Arc::downgrade(config),
            shutdown,
            _mount: mount,
        });
        Ok(())
    }
}

impl NativeWebSocketAdapter for IoAdapter {
    fn rejectClients(&self) -> Result<(), String> {
        self.accepting.store(false, Ordering::Release);
        Ok(())
    }
    fn register(
        &self,
        app: NestApplicationContext,
        config: Arc<ApplicationConfig>,
        _: Arc<dyn AbstractHttpAdapter>,
    ) -> StreamFuture {
        if let Err(err) = self.gateways.discover(&app) {
            return Box::pin(async move { Err(err) });
        }
        let result = self.attach(&config);
        Box::pin(async move { result })
    }
    fn acceptClients(&self) -> Result<(), String> {
        self.accepting.store(true, Ordering::Release);
        Ok(())
    }
    fn close(&self) -> StreamFuture {
        self.accepting.store(false, Ordering::Release);
        let attachment = self.attachment.lock().unwrap().take();
        Box::pin(async move {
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
    let client = GatewayClient::new(id.to_string(), namespace.clone(), {
        let namespace = namespace.clone();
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
    let (sender, mut messages) = mpsc::channel::<(String, Value, AckSender)>(capacity);
    let (closed, mut disconnect) = watch::channel(false);
    for event in controller.getEvents(&namespace) {
        let (sender, name) = (sender.clone(), event.clone());
        socket.on(
            event,
            move |socket: SocketRef, TryData(data): TryData<Value>, ack: AckSender| {
                let Ok(data) = data else {
                    let _ = socket.emit("exception", &"Invalid Socket.IO payload");
                    return;
                };
                if sender.try_send((name.clone(), data, ack)).is_err() {
                    let _ = socket.disconnect();
                }
            },
        );
    }
    drop(sender);
    socket.on_disconnect(move || {
        closed.send_replace(true);
    });
    tokio::spawn(async move {
        if socket.connected() {
            let mut jobs = tokio::task::JoinSet::new();
            let serve = async {
                let exceptions = BaseWsExceptionFilter::default();
                if let Err(error) = controller.handleConnection(client.clone()).await {
                    let exception = exceptions.handleError(&error, None);
                    let _ = socket.emit(&exception.event, &exception.data);
                    let _ = socket.clone().disconnect();
                    return;
                }
                loop {
                    while jobs.try_join_next().is_some() {}
                    if jobs.len() >= concurrency {
                        jobs.join_next().await;
                        continue;
                    }
                    let Some((event, data, ack)) = messages.recv().await else {
                        break;
                    };
                    let (socket, controller, client) =
                        (socket.clone(), controller.clone(), client.clone());
                    jobs.spawn(async move {
                        let exceptions = BaseWsExceptionFilter::default();
                        match controller
                            .handleMessage(&event, data.clone(), client.clone())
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
                                    let _ = ack.send(&value);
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
                    });
                }
                while jobs.join_next().await.is_some() {}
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
