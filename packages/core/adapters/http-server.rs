//! Rust-only TCP listener, Hyper HTTP/1 transport and bounded async scheduling.
//! This module is separate from the upstream-mapped router/DI implementation.
use super::{
    HttpBoundAddress, HttpListenTarget, HttpListenerInfo, HttpRequest, HttpResponse, HttpValue,
    hyper_http_adapter::DeferredHttpBody,
};
use crate::{
    NestApplication,
    helpers::json_value::to_json,
};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response, StatusCode,
    body::{Body, Frame, Incoming, SizeHint},
    header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderName, HeaderValue, TRANSFER_ENCODING},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    sync::{Mutex, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

pub type WireBody = UnsyncBoxBody<Bytes, io::Error>;
pub trait NativeHttpStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> NativeHttpStream for T {}
pub type TcpHandshakeFuture =
    Pin<Box<dyn Future<Output = io::Result<Box<dyn NativeHttpStream>>> + Send>>;
pub type TcpHandshake = Arc<dyn Fn(TcpStream) -> TcpHandshakeFuture + Send + Sync>;
#[derive(Clone, Debug)]
pub struct HttpServerOptions {
    pub maxConnections: usize,
    pub maxBodyBytes: usize,
    pub bodyReadTimeout: Duration,
    pub headerReadTimeout: Duration,
    pub shutdownTimeout: Duration,
}
impl Default for HttpServerOptions {
    fn default() -> Self {
        Self {
            maxConnections: 1024,
            maxBodyBytes: 1024 * 1024,
            bodyReadTimeout: Duration::from_secs(30),
            headerReadTimeout: Duration::from_secs(10),
            shutdownTimeout: Duration::from_secs(10),
        }
    }
}
impl HttpServerOptions {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.maxConnections == 0
            || self.maxBodyBytes == 0
            || self.bodyReadTimeout.is_zero()
            || self.headerReadTimeout.is_zero()
            || self.shutdownTimeout.is_zero()
        {
            return Err("HTTP server limits and timeouts must be positive".into());
        }
        Ok(())
    }
}
struct Running {
    info: HttpListenerInfo,
    shutdown: watch::Sender<bool>,
    task: std::sync::Arc<Mutex<ListenerTask>>,
}
enum ListenerTask {
    Running(JoinHandle<Result<(), String>>),
    Finished(Result<(), String>),
}
impl ListenerTask {
    fn active(&self) -> bool {
        matches!(self, Self::Running(task) if !task.is_finished())
    }
    async fn join(&mut self) -> Result<(), String> {
        if let Self::Running(task) = self {
            let result = task
                .await
                .map_err(|e| format!("HTTP server task failed: {e}"))
                .and_then(|v| v);
            *self = Self::Finished(result);
        }
        match self {
            Self::Finished(result) => result.clone(),
            Self::Running(_) => unreachable!(),
        }
    }
}
impl Running {
    fn active(&self) -> bool {
        !*self.shutdown.borrow() && self.task.try_lock().is_ok_and(|task| task.active())
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        // No task owns the application listener-control Arc, so last-owner drop
        // signals termination without an Arc cycle. Explicit close joins it.
        let _ = self.shutdown.send(true);
    }
}
#[derive(Default)]
enum State {
    #[default]
    Idle,
    Running(Running),
    Closed(Result<(), String>),
}
#[derive(Default)]
pub struct ServerControl {
    state: Mutex<State>,
    stop_lock: Mutex<()>,
    // A ServerControl binds at most once. Keep synchronous protocol queries
    // independent of the asynchronous listener state lock.
    secure: std::sync::OnceLock<bool>,
}
impl ServerControl {
    pub(crate) fn secure(&self) -> Option<bool> {
        self.secure.get().copied()
    }
    pub(crate) async fn listen(
        &self,
        app: &NestApplication,
        host: &str,
        port: u16,
        options: HttpServerOptions,
    ) -> Result<SocketAddr, String> {
        let info = self
            .listenTarget(
                app,
                HttpListenTarget::Tcp {
                    host: host.to_owned(),
                    port,
                },
                options,
            )
            .await?;
        match info.address {
            HttpBoundAddress::Tcp(addr) => Ok(addr),
            HttpBoundAddress::Ipc(_) => Err("expected TCP listener address".into()),
        }
    }
    pub(crate) async fn listenTarget(
        &self,
        app: &NestApplication,
        target: HttpListenTarget,
        options: HttpServerOptions,
    ) -> Result<HttpListenerInfo, String> {
        options.validate()?;
        app.init().await?;
        let mut state = self.state.lock().await;
        match &*state {
            State::Closed(_) => return Err("application has closed".into()),
            State::Running(r) if r.active() => return Err("HTTP server already listening".into()),
            State::Running(_) => {
                return Err(
                    "HTTP listener has stopped; close the application before creating another"
                        .into(),
                );
            }
            State::Idle => {}
        }
        let handshake = app
            .getApplicationContext()
            .applicationConfig()
            .tcpHandshake
            .get()
            .cloned();
        let (listener, address) = match target {
            HttpListenTarget::Tcp { host, port } => {
                let listener = TcpListener::bind((host.as_str(), port))
                    .await
                    .map_err(|e| format!("HTTP bind failed: {e}"))?;
                let addr = listener.local_addr().map_err(|e| e.to_string())?;
                (NativeListener::Tcp(listener), HttpBoundAddress::Tcp(addr))
            }
            HttpListenTarget::Ipc(path) => {
                if handshake.is_some() {
                    return Err("secure TCP configuration requires a TCP address".into());
                }
                #[cfg(unix)]
                {
                    // Require a trusted application-owned directory. Never remove an
                    // existing socket to make bind succeed; another process may own it.
                    let path = std::path::PathBuf::from(path);
                    let path = if path.is_absolute() {
                        path
                    } else {
                        std::env::current_dir()
                            .map_err(|e| e.to_string())?
                            .join(path)
                    };
                    let address = path.to_str().ok_or("IPC path must be UTF-8")?.to_owned();
                    let listener = tokio::net::UnixListener::bind(&path)
                        .map_err(|e| format!("HTTP IPC bind failed: {e}"))?;
                    let cleanup = UnixSocketPath::new(path)?;
                    (
                        NativeListener::Unix(listener, cleanup),
                        HttpBoundAddress::Ipc(address),
                    )
                }
                #[cfg(not(unix))]
                {
                    let _ = path;
                    return Err(
                        "native IPC listener requires Unix; supply a platform adapter on this OS"
                            .into(),
                    );
                }
            }
        };
        let info = HttpListenerInfo {
            address,
            secure: handshake.is_some(),
        };
        let (shutdown, receiver) = watch::channel(false);
        let transport = app.forTransport();
        let _ = self.secure.set(info.secure);
        app.getApplicationContext()
            .container()
            .getHttpAdapterHostRef()
            .set_listening(true);
        let task = tokio::spawn(accept_loop(
            listener,
            transport,
            receiver,
            shutdown.clone(),
            options,
            handshake,
        ));
        *state = State::Running(Running {
            info: info.clone(),
            shutdown,
            task: std::sync::Arc::new(Mutex::new(ListenerTask::Running(task))),
        });
        Ok(info)
    }
    pub async fn listenerInfo(&self) -> Option<HttpListenerInfo> {
        let state = self.state.lock().await;
        match &*state {
            State::Running(r) if r.active() => Some(r.info.clone()),
            _ => None,
        }
    }
    pub async fn address(&self) -> Option<HttpBoundAddress> {
        self.listenerInfo().await.map(|listener| listener.address)
    }
    pub async fn close(&self) -> Result<(), String> {
        self.stop().await
    }
    pub(crate) async fn stop(&self) -> Result<(), String> {
        // A cancelled stop leaves the JoinHandle available to the next caller.
        // Keep only the dedicated stop lock while awaiting the listener task;
        // active handlers can still query address() without deadlocking drain.
        let _stop = self.stop_lock.lock().await;
        let task = {
            let mut state = self.state.lock().await;
            match &*state {
                State::Running(r) => {
                    let _ = r.shutdown.send(true);
                    Some(r.task.clone())
                }
                State::Closed(result) => return result.clone(),
                State::Idle => {
                    *state = State::Closed(Ok(()));
                    None
                }
            }
        };
        let Some(task) = task else {
            return Ok(());
        };
        let mut task = task.lock().await;
        let result = task.join().await;
        // Cache the completed join result before awaiting the state mutex, so a
        // cancelled stop can never poll an already consumed JoinHandle again.
        *self.state.lock().await = State::Closed(result.clone());
        result
    }
}
enum NativeListener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener, UnixSocketPath),
}
enum AcceptedStream {
    Tcp(TcpStream, SocketAddr),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}
impl NativeListener {
    async fn accept(&self) -> io::Result<AcceptedStream> {
        match self {
            Self::Tcp(listener) => listener
                .accept()
                .await
                .map(|(socket, peer)| AcceptedStream::Tcp(socket, peer)),
            #[cfg(unix)]
            Self::Unix(listener, _cleanup) => listener
                .accept()
                .await
                .map(|(socket, _)| AcceptedStream::Unix(socket)),
        }
    }
}
/// Clean up only the socket node this listener bound, not a replacement or a
/// regular file. The path's parent must be controlled by the application.
#[cfg(unix)]
struct UnixSocketPath {
    path: std::path::PathBuf,
    dev: u64,
    ino: u64,
}
#[cfg(unix)]
impl UnixSocketPath {
    fn new(path: std::path::PathBuf) -> Result<Self, String> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        let m = std::fs::symlink_metadata(&path).map_err(|e| e.to_string())?;
        if !m.file_type().is_socket() {
            return Err("bound IPC path was replaced".into());
        }
        Ok(Self {
            path,
            dev: m.dev(),
            ino: m.ino(),
        })
    }
}
#[cfg(unix)]
impl Drop for UnixSocketPath {
    fn drop(&mut self) {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        if std::fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.file_type().is_socket() && m.dev() == self.dev && m.ino() == self.ino)
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}
async fn accept_loop(
    listener: NativeListener,
    app: NestApplication,
    mut shutdown: watch::Receiver<bool>,
    shutdown_sender: watch::Sender<bool>,
    options: HttpServerOptions,
    handshake: Option<TcpHandshake>,
) -> Result<(), String> {
    struct ListeningGuard(crate::NestApplicationContext);
    impl Drop for ListeningGuard {
        fn drop(&mut self) {
            self.0
                .container()
                .getHttpAdapterHostRef()
                .set_listening(false);
        }
    }
    let _listening = ListeningGuard(app.getApplicationContext().clone());
    let mut connections = JoinSet::new();
    let result = loop {
        if *shutdown.borrow() {
            break Ok(());
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept(), if connections.len() < options.maxConnections => {
                match accepted {
                    Ok(AcceptedStream::Tcp(socket, peer)) => { connections.spawn(serve_tcp(socket, peer, app.clone(), shutdown.clone(), options.clone(), handshake.clone())); }
                    #[cfg(unix)]
                    Ok(AcceptedStream::Unix(socket)) => { connections.spawn(serve_connection(socket, None, app.clone(), shutdown.clone(), options.clone())); }
                    Err(e) => break Err(format!("HTTP accept failed: {e}")),
                }
            }
        }
    };
    drop(listener); // Release the TCP port or owned IPC path before draining requests.
    // An accept failure must also notify connections. They should not wait
    // until the forced-abort deadline simply because no caller invoked close.
    let _ = shutdown_sender.send(true);
    let drained = if timeout(options.shutdownTimeout, async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
        Err("HTTP graceful shutdown timed out; remaining connections cancelled".to_owned())
    } else {
        Ok(())
    };
    result.and(drained)
}

async fn serve_tcp(
    socket: TcpStream,
    peer: SocketAddr,
    app: NestApplication,
    mut shutdown: watch::Receiver<bool>,
    options: HttpServerOptions,
    handshake: Option<TcpHandshake>,
) {
    let Some(handshake) = handshake else {
        return serve_connection(socket, Some(peer), app, shutdown, options).await;
    };
    if *shutdown.borrow() {
        return;
    }
    let secure = tokio::select! {
        biased;
        _ = shutdown.changed() => return,
        result = timeout(options.headerReadTimeout, handshake(socket)) => result,
    };
    if let Ok(Ok(socket)) = secure {
        serve_connection(socket, Some(peer), app, shutdown, options).await;
    }
}
/// Observe fatal source failures independently of Hyper body polling. A watch
/// slot is replaced for each HTTP/1 response; no detached per-response task.
async fn waitForBodyAbort(
    mut slot: watch::Receiver<Option<crate::router::streaming_body::BodyAbortSignal>>,
) {
    loop {
        let active = slot.borrow_and_update().clone();
        if let Some(mut signal) = active {
            tokio::select! {
                biased;
                result = slot.changed() => { if result.is_err() { return std::future::pending::<()>().await; } }
                failed = async { signal.wait_for(|failed| *failed).await.is_ok() } => {
                    if failed { return; }
                    // The producer was dropped normally, not aborted. Wait
                    // for the next response instead of spinning on a closed watch.
                    if slot.changed().await.is_err() { return std::future::pending::<()>().await; }
                }
            }
        } else if slot.changed().await.is_err() {
            return std::future::pending::<()>().await;
        }
    }
}
async fn serve_connection<T: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    socket: T,
    peer: Option<SocketAddr>,
    app: NestApplication,
    mut shutdown: watch::Receiver<bool>,
    options: HttpServerOptions,
) {
    // Existing ConnectionClosedHook exposes a TCP SocketAddr. IPC has no
    // IP address; do not fabricate one or mislabel it as a network peer.
    let mut observer = peer.map(|peer| {
        super::wire_observer::ConnectionObserver::new(
            app.httpHooksSnapshot().connectionClosed,
            peer,
        )
    });
    let header_timeout = options.headerReadTimeout;
    let (abort_slot, abort_rx) =
        watch::channel(None::<crate::router::streaming_body::BodyAbortSignal>);
    let service = service_fn(move |request: Request<Incoming>| {
        let app = app.clone();
        let options = options.clone();
        let abort_slot = abort_slot.clone();
        async move {
            // HTTP/1 processes response bodies in order; retire the previous
            // signal before starting another response on this connection.
            abort_slot.send_replace(None);
            let mounted = app
                .getApplicationContext()
                .applicationConfig()
                .httpServices
                .get(request.uri().path());
            let mut response = if let Some(mounted) = mounted {
                match crate::helpers::rethrow::invoke_callback(|| mounted(request)).await {
                    Ok(response) => response,
                    Err(_) => Response::builder()
                        .status(500)
                        .body(
                            Full::new(Bytes::new())
                                .map_err(|never| match never {})
                                .boxed_unsync(),
                        )
                        .expect("static HTTP response"),
                }
            } else {
                serve_request(&app, request, peer.map(|peer| peer.ip()), &options).await
            };
            abort_slot.send_replace(
                response
                    .extensions_mut()
                    .remove::<crate::router::streaming_body::BodyAbortSignal>(),
            );
            Ok::<_, Infallible>(response)
        }
    });
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(header_timeout);
    let connection = builder
        .serve_connection(TokioIo::new(socket), service)
        .with_upgrades();
    tokio::pin!(connection);
    if *shutdown.borrow() {
        connection.as_mut().graceful_shutdown();
    }
    let abort = waitForBodyAbort(abort_rx);
    tokio::pin!(abort);
    let result: Result<(), String> = tokio::select! {
        biased;
        _ = &mut abort => Err("response producer aborted connection".into()),
        result = &mut connection => result.map_err(|error| error.to_string()),
        _ = shutdown.changed() => {
            connection.as_mut().graceful_shutdown();
            tokio::select! {
                biased;
                _ = &mut abort => Err("response producer aborted connection".into()),
                result = &mut connection => result.map_err(|error| error.to_string()),
            }
        }
    };
    if let Some(observer) = observer.as_mut() {
        observer.finish(match result {
            Ok(()) => super::ConnectionOutcome::Closed,
            Err(error) => super::ConnectionOutcome::Failed(error.to_string()),
        });
    }
}
struct IncompleteWireBody;
#[derive(Debug)]
struct RequestFailure {
    status: u16,
    message: &'static str,
}
impl RequestFailure {
    const fn new(status: u16, message: &'static str) -> Self {
        Self { status, message }
    }
}
async fn parse_request<B: Body<Data=Bytes> + Send + Unpin>(
    mut request: Request<B>,
    ip: Option<IpAddr>,
    options: &HttpServerOptions,
    parser: super::body_parser::BodyParserSnapshot,
) -> Result<
    (
        HttpRequest,
        Option<crate::exceptions::base_exception_filter::HttpError>,
    ),
    RequestFailure,
> {
    let uri = request.uri();
    let path = uri.path_and_query().map_or("/", |v| v.as_str());
    let mut parsed = HttpRequest::new(request.method().as_str(), path);
    parsed.extensions.insert(request.version());
    // HTTP methods are case-sensitive. Keep the actual wire token for CSRF
    // rather than silently treating an extension method such as "get" as GET.
    parsed.method = request.method().as_str().to_owned();
    parsed.ip = ip.map(|ip| ip.to_string()); // Never trust unconfigured forwarded headers.
    if let Some(query) = uri.query() {
        parsed.query = parse_form(query.as_bytes());
    }
    for (name, value) in request.headers() {
        let value = value
            .to_str()
            .map_err(|_| RequestFailure::new(400, "Invalid request header"))?;
        parsed
            .headers
            .entry(name.as_str().into())
            .or_default()
            .push(value.into());
    }
    if parsed
        .headers
        .get("host")
        .is_some_and(|values| values.len() != 1)
    {
        return Err(RequestFailure::new(400, "Invalid Host header"));
    }
    if let Some(authority) = uri.authority() {
        let host = authority.as_str();
        if let Some(existing) = parsed.header("host") {
            if !existing.eq_ignore_ascii_case(host) {
                return Err(RequestFailure::new(400, "Conflicting request authority"));
            }
        } else {
            parsed.setHeader("host", host);
        }
    }
    if (request.version() == hyper::Version::HTTP_11 && parsed.header("host").is_none())
        || parsed
            .header("host")
            .is_some_and(|host| super::http_adapter::requestHostname(host).is_none())
    {
        return Err(RequestFailure::new(400, "Invalid Host header"));
    }
    if parsed
        .header("content-length")
        .and_then(|v| v.parse::<u64>().ok())
        .is_some_and(|n| n > options.maxBodyBytes as u64)
    {
        return Err(RequestFailure::new(413, "Request body too large"));
    }
    if parsed.headerValues("content-type").count() > 1 {
        return Err(RequestFailure::new(400, "Conflicting Content-Type headers"));
    }
    let content_type = parsed
        .header("content-type")
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    use crate::exceptions::base_exception_filter::HttpError;
    let codings = parsed
        .headerValues("content-encoding")
        .flat_map(|line| line.split(','))
        .map(|coding| coding.trim().to_ascii_lowercase())
        .filter(|coding| coding != "identity")
        .collect::<Vec<_>>();
    // RawBody/custom decoders intentionally preserve the buffered wire contract.
    // With incremental storage selected, both identity and compressed multipart
    // requests are streamed through bounded readers, under a single deadline.
    if parser.options.enabled
        && !parser.options.rawBody
        && parser.decoder(&content_type).is_none()
        && !parser.mounts.contains_key(&content_type)
        && content_type == "multipart/form-data"
        && let (Some(limits), Some(streaming)) = (
            parser.multipart.as_ref(),
            parser.streamingUploadStorage.as_ref(),
        )
    {
        use super::payload_options::{
            UploadByteStream, bounded_upload_stream, decode_upload_stream,
        };
        use std::sync::{
            Arc,
            atomic::{AtomicU16, Ordering},
        };
        if !codings.is_empty() && parser.decompression.is_none() {
            parsed.extensions.insert(IncompleteWireBody);
            return Ok((
                parsed,
                Some(HttpError::new(415, "Unsupported Content-Encoding")),
            ));
        }
        let status = Arc::new(AtomicU16::new(0));
        let result = timeout(options.bodyReadTimeout, async {
            let stream: UploadByteStream<'_> =
                Box::pin(request.body_mut().into_data_stream().map(|item| {
                    item.map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "Invalid request body")
                    })
                }));
            let stream = bounded_upload_stream(stream, options.maxBodyBytes, status.clone());
            let mut stream = if let Some(config) = parser.decompression.as_ref() {
                decode_upload_stream(stream, &codings, config.maxDecodedBytes, status.clone())?
            } else {
                stream
            };
            super::payload_options::parse_multipart_stream(
                &mut parsed,
                stream.as_mut(),
                limits,
                parser.uploadStorage.as_ref(),
                Some(streaming),
            )
            .await?;
            // Multer can finish at the closing boundary before the decoder has
            // validated its checksum/trailer. Do not publish a successful upload
            // before consuming the entire encoded and decoded stream.
            while let Some(item) = stream.next().await {
                item.map_err(|_| HttpError::new(400, "Invalid compressed request body"))?;
            }
            Ok::<(), HttpError>(())
        })
        .await;
        let error = match result {
            Err(_) => Some(HttpError::new(408, "Request body timeout")),
            Ok(result) => match status.load(Ordering::Acquire) {
                413 => Some(HttpError::new(413, "Request body too large")),
                400 => Some(HttpError::new(400, "Invalid request body")),
                _ => result.err(),
            },
        };
        if error.is_some() {
            // Parsing may have already finalized an upload before a later
            // checksum/size failure. Drop leases and never expose partial files
            // to request error handlers as successfully completed uploads.
            parsed.file = None;
            parsed.files = None;
            parsed.body = HttpValue::Null;
            parsed.extensions.remove::<super::StoredUploads>();
            parsed.extensions.insert(IncompleteWireBody);
        }
        return Ok((parsed, error));
    }
    let wire_bytes = timeout(options.bodyReadTimeout, async {
        let mut bytes = BytesMut::new();
        while let Some(frame) = request.body_mut().frame().await {
            let frame = frame.map_err(|_| RequestFailure::new(400, "Invalid request body"))?;
            if let Ok(data) = frame.into_data() {
                if data.len() > options.maxBodyBytes.saturating_sub(bytes.len()) {
                    return Err(RequestFailure::new(413, "Request body too large"));
                }
                bytes.extend_from_slice(&data);
            }
        }
        Ok::<_, RequestFailure>(bytes.to_vec())
    })
    .await
    .map_err(|_| RequestFailure::new(408, "Request body timeout"))??;
    let mount = parser.mounts.get(&content_type);
    if let Some(mount) = mount {
        parsed.extensions.insert(super::body_parser::ParserBoundary(mount.boundary));
    }
    let failure = if parser.options.enabled || mount.is_some() {
        // Custom decoders retain the CP36 contract: they receive original wire bytes.
        if mount.and_then(|m| m.limit).is_some_and(|limit| wire_bytes.len() > limit) {
            Some(HttpError::new(413, "Request body too large"))
        } else if let Some(decoder) = parser.decoder(&content_type) {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| decoder(&parsed, &wire_bytes)))
                .unwrap_or_else(|_| Err(HttpError::Unknown("body decoder panicked".into())))
            {
                Ok(value) => {
                    parsed.body = value;
                    None
                }
                Err(error) => Some(error),
            }
        } else {
            let decoded = if codings.is_empty() {
                Ok(wire_bytes.clone())
            } else if let Some(config) = parser.decompression.as_ref() {
                super::payload_options::decode_content(wire_bytes.clone(), codings, config.maxDecodedBytes)
                    .await
            } else {
                Err(HttpError::new(415, "Unsupported Content-Encoding"))
            };
            match decoded {
                Ok(decoded)
                    if mount.is_none() && content_type == "multipart/form-data" && parser.multipart.is_some() =>
                {
                    super::payload_options::parse_multipart(
                        &mut parsed,
                        decoded,
                        parser.multipart.as_ref().unwrap(),
                        parser.uploadStorage.as_ref(),
                        parser.streamingUploadStorage.as_ref(),
                    )
                    .await
                    .err()
                }
                Ok(decoded) if mount.and_then(|m| m.limit).is_some_and(|n| decoded.len() > n) =>
                    Some(HttpError::new(413, "Request body too large")),
                Ok(decoded) => match parse_body(&decoded, mount.map_or(content_type.as_str(), |m| m.kind.mediaType()), parsed.header("content-type")) {
                    Ok(value) => {
                        parsed.body = value;
                        None
                    }
                    Err(error) => Some(error),
                },
                Err(error) => Some(error),
            }
        }
    } else {
        None
    };
    if parser.options.rawBody {
        parsed.rawBody = wire_bytes;
    }
    Ok((parsed, failure))
}
fn parse_form(bytes: &[u8]) -> BTreeMap<String, HttpValue> {
    let mut values = BTreeMap::new();
    for (name, value) in form_urlencoded::parse(bytes) {
        use std::collections::btree_map::Entry;
        let value = HttpValue::String(value.into_owned());
        match values.entry(name.into_owned()) {
            Entry::Vacant(entry) => {
                entry.insert(value);
            }
            Entry::Occupied(mut entry) => match entry.get_mut() {
                HttpValue::Array(items) => items.push(value),
                existing => {
                    *existing = HttpValue::Array(vec![existing.clone(), value]);
                }
            },
        }
    }
    values
}
#[path = "body-codec.rs"]
mod body_codec;
use body_codec::parse_body;
pub(super) use body_codec::map_parser_exception;
pub use body_codec::{parseLimit, getCharset, decode};

impl NestApplication {
    /// Run the HTTP parser, middleware, route and wire encoders without opening a port.
    /// The response remains a stream, including cancellation and finish observers.
    pub async fn inject(&self, request: Request<Bytes>) -> Result<Response<WireBody>, String> {
        self.injectWithOptions(request, &HttpServerOptions::default()).await
    }
    pub async fn injectWithOptions(&self, mut request: Request<Bytes>, options: &HttpServerOptions) -> Result<Response<WireBody>, String> {
        options.validate()?;
        self.init().await?;
        if !request.headers().contains_key(hyper::header::HOST) {
            let host = request.uri().authority().map_or("localhost", |a| a.as_str());
            let value = HeaderValue::from_str(host).map_err(|e| e.to_string())?;
            request.headers_mut().insert(hyper::header::HOST, value);
        }
        Ok(serve_request(self, request.map(Full::new), Some(std::net::Ipv4Addr::LOCALHOST.into()), options).await)
    }
}
#[derive(Default)]
pub(crate) struct WireFinish(pub std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

async fn serve_request<B: Body<Data=Bytes> + Send + Unpin>(
    app: &NestApplication,
    request: Request<B>,
    ip: Option<IpAddr>,
    options: &HttpServerOptions,
) -> Response<WireBody> {
    let method = request.method().as_str().to_owned();
    let path = request.uri().path().to_owned();
    let hooks = app.httpHooksSnapshot();
    let mut hook = hooks.bodyFinished;
    let finish = hooks.finish.map(|_| std::sync::Arc::new(WireFinish::default()));
    let response = serve_request_inner(app, request, ip, options, finish.clone()).await;
    if let Some(slot) = finish {
        let previous = hook;
        hook = Some(std::sync::Arc::new(move |event| {
            let callback = slot.0.lock().unwrap().take();
            if event.outcome == super::ResponseBodyOutcome::Consumed
                && let Some(callback) = callback {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(callback));
            }
            if let Some(previous) = &previous { previous(event); }
        }));
    }
    let status = response.status().as_u16();
    let (parts, body) = response.into_parts();
    Response::from_parts(
        parts,
        super::wire_observer::observe(body, hook, method, path, status),
    )
}
async fn serve_request_inner<B: Body<Data=Bytes> + Send + Unpin>(
    app: &NestApplication,
    request: Request<B>,
    ip: Option<IpAddr>,
    options: &HttpServerOptions,
    finish: Option<std::sync::Arc<WireFinish>>,
) -> Response<WireBody> {
    let head = request.method() == hyper::Method::HEAD;
    let payload = app.bodyParserSnapshot();
    let (request, failure) = match parse_request(request, ip, options, payload.clone()).await {
        Ok(r) => r,
        Err(e) => {
            let mut response = error_response(e.status, e.message, head);
            response
                .headers_mut()
                .insert(hyper::header::CONNECTION, HeaderValue::from_static("close"));
            return response;
        }
    };
    let accept_encoding = request
        .headerValues("accept-encoding")
        .cloned()
        .collect::<Vec<_>>();
    let has_range = request.header("range").is_some();
    let incomplete_body = request.extensions.get::<IncompleteWireBody>().is_some();
    if let Some(slot) = &finish { request.extensions.insert(std::sync::Arc::downgrade(slot)); }
    let response = match failure {
        Some(error) => app.dispatchBodyError(request, error).await,
        None => app.dispatch(request).await,
    };
    let mut response = match response {
        Ok(response) => match wire_response(
            response,
            head,
            payload.compression.as_ref(),
            &accept_encoding,
            has_range,
        )
        .await
        {
            Ok(response) => response,
            Err(_) => {
                if let Some(slot) = finish { slot.0.lock().unwrap().take(); }
                error_response(500, "Internal server error", head)
            }
        },
        Err(_) => error_response(500, "Internal server error", head),
    };
    if incomplete_body {
        response
            .headers_mut()
            .insert(hyper::header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}
fn full(body: Bytes) -> WireBody {
    Full::new(body)
        .map_err(|never| match never {})
        .boxed_unsync()
}
fn error_response(status: u16, message: &str, head: bool) -> Response<WireBody> {
    let value = serde_json::json!({"statusCode": status, "message":message});
    let mut response = Response::new(full(if head {
        Bytes::new()
    } else {
        Bytes::from(value.to_string())
    }));
    *response.status_mut() =
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}
/// Exact-size wrapper for trustworthy sources. Invalid length is a body error;
/// no stale caller-supplied Content-Length is forwarded to Hyper.
struct LengthBody {
    inner: WireBody,
    remaining: u64,
    failed: bool,
}
impl Body for LengthBody {
    type Data = Bytes;
    type Error = io::Error;
    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        use std::task::Poll;
        let this = self.get_mut();
        if this.failed {
            return Poll::Ready(None);
        }
        match std::pin::Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(bytes) = frame.data_ref() {
                    if bytes.len() as u64 > this.remaining {
                        this.failed = true;
                        return Poll::Ready(Some(Err(io::Error::other(
                            "response exceeded declared length",
                        ))));
                    }
                    this.remaining -= bytes.len() as u64;
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(None) if this.remaining != 0 => {
                this.failed = true;
                Poll::Ready(Some(Err(io::Error::other(
                    "response ended before declared length",
                ))))
            }
            Poll::Ready(Some(Err(error))) => {
                this.failed = true;
                Poll::Ready(Some(Err(error)))
            }
            other => other,
        }
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(if self.failed { 0 } else { self.remaining })
    }
    fn is_end_stream(&self) -> bool {
        self.failed || (self.remaining == 0 && self.inner.is_end_stream())
    }
}
fn header(response: &HttpResponse, key: &str) -> Option<String> {
    response
        .headers
        .iter()
        .filter(|(n, _)| n.eq_ignore_ascii_case(key))
        .flat_map(|(_, v)| v)
        .next()
        .cloned()
}
fn compression_allowed(
    response: &HttpResponse,
    status: StatusCode,
    head: bool,
    has_range: bool,
    content_type: Option<&str>,
) -> bool {
    !head
        && !status.is_informational()
        && !matches!(
            status,
            StatusCode::NO_CONTENT
                | StatusCode::RESET_CONTENT
                | StatusCode::NOT_MODIFIED
                | StatusCode::PARTIAL_CONTENT
        )
        && !has_range
        && header(response, "content-encoding").is_none()
        && header(response, "content-range").is_none()
        && !response
            .headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case("cache-control"))
            .flat_map(|(_, v)| v)
            .flat_map(|v| v.split(','))
            .any(|v| v.trim().eq_ignore_ascii_case("no-transform"))
        && header(response, "content-type")
            .as_deref()
            .or(content_type)
            .is_some_and(super::payload_options::compressible)
}
fn vary_encoding(response: &mut HttpResponse) {
    let exists = response
        .headers
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case("vary"))
        .flat_map(|(_, v)| v)
        .flat_map(|v| v.split(','))
        .any(|v| v.trim() == "*" || v.trim().eq_ignore_ascii_case("accept-encoding"));
    if !exists {
        response
            .headers
            .entry("vary".into())
            .or_default()
            .push("Accept-Encoding".into());
    }
}
fn mark_encoded(response: &mut HttpResponse) {
    response
        .headers
        .insert("content-encoding".into(), vec!["gzip".into()]);
    // Keep a weak validator (semantic equivalence), never a strong byte validator.
    response.headers.retain(|name, values| {
        if name.eq_ignore_ascii_case("etag") {
            return values.iter().all(|v| v.starts_with("W/"));
        }
        ![
            "content-md5",
            "digest",
            "content-digest",
            "repr-digest",
            "content-length",
            "accept-ranges",
        ]
        .iter()
        .any(|k| name.eq_ignore_ascii_case(k))
    });
}
fn gzip_stream(body: WireBody, level: u32) -> WireBody {
    // All native response frames are data, not HTTP trailers. The reader owns
    // the original body and its request lease until EOF or cancellation.
    let source = tokio_util::io::StreamReader::new(body.into_data_stream());
    let encoder = async_compression::tokio::bufread::GzipEncoder::with_quality(
        source,
        async_compression::Level::Precise(level as i32),
    );
    let frames =
        tokio_util::io::ReaderStream::with_capacity(encoder, 32 * 1024).map(|v| v.map(Frame::data));
    StreamBody::new(frames).boxed_unsync()
}
async fn wire_response(
    mut response: HttpResponse,
    head: bool,
    compression: Option<&super::CompressionOptions>,
    accept_encoding: &[String],
    has_range: bool,
) -> Result<Response<WireBody>, String> {
    let status = StatusCode::from_u16(response.status.unwrap_or(200)).map_err(|e| e.to_string())?;
    let empty = head
        || status.is_informational()
        || status == StatusCode::NO_CONTENT
        || status == StatusCode::RESET_CONTENT
        || status == StatusCode::NOT_MODIFIED;
    let mut content_type = None;
    let mut buffered = None;
    let mut abort_signal = None;
    let streaming = if empty {
        buffered = Some(Bytes::new());
        None
    } else if let Some(value) = response.body.take() {
        if let Some(deferred) = value.downcast_ref::<DeferredHttpBody>() {
            let state = deferred.take()?;
            let length = state.0.length();
            abort_signal = state.0.abortSignal();
            let stream = futures_util::stream::unfold(Some(state), |state| async move {
                let (mut readable, lease, lifetime) = state?;
                match readable.next().await {
                    Ok(Some(chunk)) => Some((
                        Ok::<_, io::Error>(Frame::data(Bytes::from(chunk))),
                        Some((readable, lease, lifetime)),
                    )),
                    Ok(None) => None,
                    Err(_) => Some((Err(io::Error::other("response stream failed")), None)),
                }
            });
            let stream = StreamBody::new(stream.fuse()).boxed_unsync();
            Some(if let Some(remaining) = length {
                LengthBody {
                    inner: stream,
                    remaining,
                    failed: false,
                }
                .boxed_unsync()
            } else {
                stream
            })
        } else {
            buffered = Some(
                if let Some(value) = value.downcast_ref::<serde_json::Value>() {
                    content_type = Some("application/json; charset=utf-8");
                    Bytes::from(serde_json::to_vec(value).map_err(|e| e.to_string())?)
                } else if let Some(value) = value.downcast_ref::<HttpValue>() {
                    match value {
                        HttpValue::Null => Bytes::new(),
                        HttpValue::String(s) => {
                            content_type = Some("text/html; charset=utf-8");
                            Bytes::copy_from_slice(s.as_bytes())
                        }
                        HttpValue::Bytes(b) => {
                            content_type = Some("application/octet-stream");
                            Bytes::copy_from_slice(b)
                        }
                        other => {
                            content_type = Some("application/json; charset=utf-8");
                            Bytes::from(
                                serde_json::to_vec(&to_json(other)?).map_err(|e| e.to_string())?,
                            )
                        }
                    }
                } else if let Some(text) = value.downcast_ref::<String>().map(String::as_str)
                    .or_else(|| value.downcast_ref::<&'static str>().copied())
                {
                    // Manual HttpServer handlers return an erased Instance directly,
                    // without the controller macro's IntoNativeResponse conversion.
                    content_type = Some("text/html; charset=utf-8");
                    Bytes::copy_from_slice(text.as_bytes())
                } else if let Some(bytes) = value.downcast_ref::<Vec<u8>>() {
                    content_type = Some("application/octet-stream");
                    Bytes::copy_from_slice(bytes)
                } else if let Some(bytes) = value.downcast_ref::<Bytes>() {
                    content_type = Some("application/octet-stream");
                    bytes.clone()
                } else if value.is::<()>() {
                    Bytes::new()
                } else {
                    return Err("unsupported HTTP response type".into());
                },
            );
            None
        }
    } else {
        buffered = Some(Bytes::new());
        None
    };
    if compression.is_some()
        && (head || status == StatusCode::NOT_MODIFIED)
        && compression_allowed(&response, StatusCode::OK, false, has_range, content_type)
    {
        vary_encoding(&mut response);
        if head && super::payload_options::accepts_gzip(accept_encoding) {
            response
                .headers
                .retain(|n, _| !n.eq_ignore_ascii_case("content-length"));
        }
    }
    let allowed = compression_allowed(&response, status, empty, has_range, content_type);
    let preferences = super::payload_options::EncodingPreferences::parse(accept_encoding);
    let identity = preferences.accepts_identity();
    let prefer_gzip = preferences.prefers_gzip();
    let existing_coding = response
        .headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("content-encoding"))
        .flat_map(|(_, values)| values)
        .cloned()
        .collect::<Vec<_>>();
    let mut encoded = false;
    let body = if let Some(stream) = streaming {
        let length = stream.size_hint().exact();
        if let Some(config) = compression.filter(|c| {
            c.streaming && allowed && (!identity || length.is_none_or(|n| n >= c.minBytes as u64))
        }) {
            vary_encoding(&mut response);
            if prefer_gzip {
                mark_encoded(&mut response);
                encoded = true;
                gzip_stream(stream, config.level)
            } else {
                stream
            }
        } else {
            stream
        }
    } else {
        let mut bytes = buffered.unwrap_or_default();
        if let Some(config) = compression.filter(|c| {
            allowed && (!identity || bytes.len() >= c.minBytes) && bytes.len() <= c.maxBytes
        }) {
            vary_encoding(&mut response);
            if prefer_gzip {
                bytes = super::payload_options::gzip(bytes, config.level).await?;
                mark_encoded(&mut response);
                encoded = true;
            }
        }
        full(bytes)
    };
    // Existing pre-encoded representations must also satisfy the request.
    // Do not send an unaccepted identity body merely because compression was
    // disabled, below threshold, prohibited by no-transform, or a range/SSE.
    let representation_acceptable = encoded
        || if existing_coding.is_empty() {
            identity
        } else {
            existing_coding
                .iter()
                .flat_map(|line| line.split(','))
                .map(|v| v.trim().to_ascii_lowercase())
                .all(|v| !v.is_empty() && preferences.quality(&v) > 0)
        };
    // Even with compression disabled the representation can vary by acceptance.
    if !empty || head {
        vary_encoding(&mut response);
    }
    if !empty && !representation_acceptable {
        // No body: avoid replying with an identity JSON error which is itself
        // the representation the client refused. Drop the original stream/lease.
        drop(body);
        let mut rejection = Response::new(full(Bytes::new()));
        *rejection.status_mut() = StatusCode::NOT_ACCEPTABLE;
        rejection.headers_mut().insert(
            hyper::header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
        // Preserve security/CORS/request-correlation response headers, never
        // representation/framing metadata or cookies from the discarded response.
        for (key, values) in &response.headers {
            let key_lower = key.to_ascii_lowercase();
            if !(key_lower.starts_with("access-control-")
                || matches!(
                    key_lower.as_str(),
                    "vary"
                        | "x-request-id"
                        | "x-correlation-id"
                        | "x-content-type-options"
                        | "x-frame-options"
                        | "strict-transport-security"
                        | "content-security-policy"
                        | "referrer-policy"
                        | "permissions-policy"
                ))
            {
                continue;
            }
            if let Ok(name) = HeaderName::from_bytes(key.as_bytes()) {
                for value in values {
                    if let Ok(value) = HeaderValue::from_str(value) {
                        rejection.headers_mut().append(name.clone(), value);
                    }
                }
            }
        }
        return Ok(rejection);
    }
    let mut wire = Response::new(body);
    *wire.status_mut() = status;
    for (name, values) in response.headers {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|e| e.to_string())?;
        // Hyper is responsible for wire framing. Do not forward caller-provided
        // Content-Length or Transfer-Encoding (e.g. stale fetched response length).
        if name == TRANSFER_ENCODING {
            continue;
        }
        if name == CONTENT_LENGTH {
            if head
                && !status.is_informational()
                && status != StatusCode::NO_CONTENT
                && status != StatusCode::RESET_CONTENT
                && values.len() == 1
                && values[0].parse::<u64>().is_ok()
            {
                wire.headers_mut().insert(
                    CONTENT_LENGTH,
                    HeaderValue::from_str(&values[0]).map_err(|e| e.to_string())?,
                );
            }
            continue;
        }
        for value in values {
            wire.headers_mut().append(
                name.clone(),
                HeaderValue::from_str(&value).map_err(|e| e.to_string())?,
            );
        }
    }
    if let Some(value) = content_type {
        wire.headers_mut()
            .entry(CONTENT_TYPE)
            .or_insert(HeaderValue::from_static(value));
    }
    if let Some(signal) = abort_signal {
        wire.extensions_mut().insert(signal);
    }
    Ok(wire)
}
