use super::{instance::Instance, rejected_by_pipes::RejectedByPipes};
use std::{
    any::TypeId,
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, RwLock},
};
#[derive(Clone, Debug, PartialEq)]
pub enum HttpValue {
    Null,
    Bool(bool),
    Number(f64),
    /// Exact signed integer outside the interoperable f64 integer range.
    Integer(i64),
    /// Exact unsigned integer outside the interoperable f64 integer range.
    Unsigned(u64),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<HttpValue>),
    Object(BTreeMap<String, HttpValue>),
}
impl HttpValue {
    pub fn from_i64(value: i64) -> Self {
        if (-9_007_199_254_740_991..=9_007_199_254_740_991).contains(&value) {
            Self::Number(value as f64)
        } else {
            Self::Integer(value)
        }
    }
    pub fn from_u64(value: u64) -> Self {
        if value <= 9_007_199_254_740_991 {
            Self::Number(value as f64)
        } else if let Ok(signed) = i64::try_from(value) {
            Self::Integer(signed)
        } else {
            Self::Unsigned(value)
        }
    }
    pub fn exact_integer(&self) -> Option<i128> {
        match self {
            Self::Integer(v) => Some(i128::from(*v)),
            Self::Unsigned(v) => Some(i128::from(*v)),
            Self::Number(v)
                if v.is_finite() && v.fract() == 0.0 && v.abs() <= 9_007_199_254_740_991.0 =>
            {
                Some(*v as i128)
            }
            _ => None,
        }
    }
    pub fn property(&self, key: &str) -> Option<Self> {
        match self {
            Self::Object(v) => v.get(key).cloned(),
            Self::Array(v) => {
                if key == "length" {
                    Some(Self::Number(v.len() as f64))
                } else {
                    key.parse::<usize>()
                        .ok()
                        .filter(|i| i.to_string() == key)
                        .and_then(|i| v.get(i).cloned())
                }
            }
            Self::String(v) => {
                if key == "length" {
                    Some(Self::Number(v.encode_utf16().count() as f64))
                } else {
                    let index = key.parse::<usize>().ok().filter(|i| i.to_string() == key)?;
                    let unit = v.encode_utf16().nth(index)?;
                    String::from_utf16(&[unit]).ok().map(Self::String)
                }
            }
            Self::Bytes(v) => {
                if key == "length" {
                    Some(Self::Number(v.len() as f64))
                } else {
                    key.parse::<usize>()
                        .ok()
                        .filter(|i| i.to_string() == key)
                        .and_then(|i| v.get(i).map(|b| Self::Number(*b as f64)))
                }
            }
            _ => None,
        }
    }
}
impl From<&str> for HttpValue {
    fn from(value: &str) -> Self {
        Self::String(value.into())
    }
}
pub type Headers = BTreeMap<String, Vec<String>>;
/// Configuration of the native HTTP parser, separate from transport limits.
/// Default preserves the raw body to support existing #[RawBody] handlers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HttpBodyParserOptions {
    pub enabled: bool,
    pub rawBody: bool,
}
impl Default for HttpBodyParserOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            rawBody: true,
        }
    }
}
/// Typed, request-local state for middleware, guards and handlers. A clone of
/// HttpRequest shares this store, not process-global mutable authentication data.
#[derive(Clone, Default)]
pub struct RequestExtensions(Arc<RwLock<HashMap<TypeId, Instance>>>);
impl RequestExtensions {
    pub fn insert<T: Send + Sync + 'static>(&self, value: T) -> Option<Arc<T>> {
        self.insertShared(Arc::new(value))
    }
    pub fn insertShared<T: Send + Sync + 'static>(&self, value: Arc<T>) -> Option<Arc<T>> {
        let previous = self.0.write().unwrap().insert(TypeId::of::<T>(), value);
        previous.and_then(|v| v.downcast().ok())
    }
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.0
            .read()
            .unwrap()
            .get(&TypeId::of::<T>())
            .cloned()
            .and_then(|v| v.downcast().ok())
    }
    pub fn remove<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        let previous = self.0.write().unwrap().remove(&TypeId::of::<T>());
        previous.and_then(|v| v.downcast().ok())
    }
    pub fn contains<T: Send + Sync + 'static>(&self) -> bool {
        self.0.read().unwrap().contains_key(&TypeId::of::<T>())
    }
}
/// Session set by middleware after request parsing. Use a separate typed entry
/// so other HttpValue extensions cannot overwrite it by type collision.
#[derive(Clone, Debug)]
pub struct RequestSession(pub HttpValue);
/// Cancellation/close signal for the current request (including deferred response bodies).
#[derive(Clone)]
pub struct RequestCancellation(Arc<RequestClose>);
struct RequestClose {
    signal: tokio::sync::watch::Sender<bool>,
    listeners: Mutex<BTreeMap<u64, Box<dyn FnOnce() + Send>>>,
    next: std::sync::atomic::AtomicU64,
}
/// Dropping a subscription removes only this listener. Do not run user
/// destructors under the lock, as a captured subscription can unsubscribe.
pub struct CloseSubscription(std::sync::Weak<RequestClose>, u64);
impl Drop for CloseSubscription {
    fn drop(&mut self) {
        if let Some(source) = self.0.upgrade() {
            let retired = source.listeners.lock().unwrap().remove(&self.1);
            drop(retired);
        }
    }
}
impl Default for RequestCancellation {
    fn default() -> Self {
        Self(Arc::new(RequestClose {
            signal: tokio::sync::watch::channel(false).0,
            listeners: Mutex::new(BTreeMap::new()),
            next: Default::default(),
        }))
    }
}
impl RequestCancellation {
    pub fn isCancelled(&self) -> bool {
        *self.0.signal.borrow()
    }
    /// Register synchronous cleanup for the end of the transport lease.
    /// Never run user code under the listener mutex.
    pub fn onClose(&self, listener: impl FnOnce() + Send + 'static) {
        self.register(listener);
    }
    pub fn onceClosed(&self, listener: impl FnOnce() + Send + 'static) -> CloseSubscription {
        CloseSubscription(Arc::downgrade(&self.0), self.register(listener))
    }
    fn register(&self, listener: impl FnOnce() + Send + 'static) -> u64 {
        let mut listeners = self.0.listeners.lock().unwrap();
        let id = self
            .0
            .next
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.isCancelled() {
            drop(listeners);
            listener();
        } else {
            listeners.insert(id, Box::new(listener));
        }
        id
    }
    /// Mirror an earlier socket close into this request. Response completion
    /// removes the connection listener, including when the connection stays open.
    pub fn linkCloseSource(&self, source: &Self) {
        if Arc::ptr_eq(&self.0, &source.0) {
            return;
        }
        let weak = Arc::downgrade(&self.0);
        let subscription = source.onceClosed(move || {
            if let Some(request) = weak.upgrade() {
                drop(RequestLifetime(RequestCancellation(request)));
            }
        });
        self.onClose(move || drop(subscription));
    }
    pub async fn cancelled(&self) {
        let mut receiver = self.0.signal.subscribe();
        while !*receiver.borrow_and_update() {
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}
/// Transport ownership of request lifetime; dropping the lease signals closure.
pub struct RequestLifetime(RequestCancellation);
impl Drop for RequestLifetime {
    fn drop(&mut self) {
        let close = &self.0.0;
        if close.signal.send_replace(true) {
            return;
        }
        let listeners = std::mem::take(&mut *close.listeners.lock().unwrap());
        for listener in listeners.into_values() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(listener));
        }
    }
}
#[derive(Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub headers: Headers,
    pub body: HttpValue,
    pub rawBody: Vec<u8>,
    pub params: BTreeMap<String, HttpValue>,
    pub query: BTreeMap<String, HttpValue>,
    pub hosts: BTreeMap<String, HttpValue>,
    pub session: Option<HttpValue>,
    pub extensions: RequestExtensions,
    cancellation: RequestCancellation,
    pub file: Option<HttpValue>,
    pub files: Option<HttpValue>,
    /// Named upload properties supplied by a transport, matching req[fileKey].
    pub uploadProperties: BTreeMap<String, HttpValue>,
    pub ip: Option<String>,
    pub rejected: RejectedByPipes,
    /// Trusted adapter/middleware-populated cookies; never populate signedCookies from raw headers.
    pub cookies: Option<super::parse_cookie_header::CookieRecord>,
    pub signedCookies: Option<BTreeMap<String, HttpValue>>,
    pub preparedVersion: Option<(
        super::application_options::CustomVersionExtractor,
        Vec<String>,
    )>,
    pub parsedCookies: std::sync::OnceLock<super::parse_cookie_header::CookieRecord>,
}
// A mount belongs to one invocation, never to the shared request or worker thread.
#[doc(hidden)]
pub struct RequestMount {
    pub path: String,
    pub params: BTreeMap<String, HttpValue>,
}
tokio::task_local! {
    static ACTIVE_MOUNT: Option<(Arc<HttpRequest>,Arc<RequestMount>)>;
}
struct MiddlewareBody(HttpValue);

impl HttpRequest {
    /// Replace the parsed body for subsequent middleware and route handlers.
    /// Call before next(). The current snapshot and raw wire bytes stay unchanged.
    pub fn setBody(&self, body: HttpValue) {
        self.extensions.insert(MiddlewareBody(body));
    }

    /// Capture pending middleware updates at a request pipeline boundary.
    #[doc(hidden)]
    pub fn withMiddlewareBody(self: &Arc<Self>) -> Arc<Self> {
        let Some(body) = self.extensions.get::<MiddlewareBody>() else {
            return self.clone();
        };
        if self.body == body.0 {
            return self.clone();
        }
        let mut snapshot = self.as_ref().clone();
        snapshot.body = body.0.clone();
        Arc::new(snapshot)
    }

    #[doc(hidden)]
    pub async fn scopeMount<F: std::future::Future>(
        mount: Option<(Arc<Self>, Arc<RequestMount>)>,
        future: F,
    ) -> F::Output {
        ACTIVE_MOUNT.scope(mount, future).await
    }
    fn mountedView(&self) -> Option<Arc<RequestMount>> {
        ACTIVE_MOUNT
            .try_with(|current| {
                current
                    .as_ref()
                    .filter(|(request, _)| std::ptr::eq(request.as_ref(), self))
                    .map(|(_, view)| view.clone())
            })
            .ok()
            .flatten()
    }
    pub fn url(&self) -> String {
        self.mountedView()
            .map_or_else(|| self.path.clone(), |view| view.path.clone())
    }
    pub fn originalUrl(&self) -> &str {
        &self.path
    }
    pub fn mountParams(&self) -> BTreeMap<String, HttpValue> {
        self.mountedView()
            .map_or_else(|| self.params.clone(), |view| view.params.clone())
    }
    pub fn new(method: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            method: method.into().to_ascii_uppercase(),
            path: path.into(),
            headers: Headers::new(),
            body: HttpValue::Null,
            rawBody: vec![],
            params: BTreeMap::new(),
            query: BTreeMap::new(),
            hosts: BTreeMap::new(),
            session: None,
            extensions: RequestExtensions::default(),
            cancellation: RequestCancellation::default(),
            file: None,
            files: None,
            uploadProperties: BTreeMap::new(),
            ip: None,
            rejected: RejectedByPipes::default(),
            cookies: None,
            signedCookies: None,
            preparedVersion: None,
            parsedCookies: Default::default(),
        }
    }
    pub fn cancellation(&self) -> RequestCancellation {
        self.cancellation.clone()
    }
    pub fn lifetime(&self) -> RequestLifetime {
        RequestLifetime(self.cancellation.clone())
    }
    pub fn setSession(&self, session: HttpValue) {
        self.extensions.insert(RequestSession(session));
    }
    pub fn getSession(&self) -> Option<HttpValue> {
        self.extensions
            .get::<RequestSession>()
            .map(|s| s.0.clone())
            .or_else(|| self.session.clone())
    }
    pub fn setHeader(&mut self, name: &str, value: impl Into<String>) {
        if name.eq_ignore_ascii_case("cookie") {
            self.parsedCookies.take();
        }
        self.headers
            .retain(|key, _| !key.eq_ignore_ascii_case(name));
        self.headers
            .insert(name.to_ascii_lowercase(), vec![value.into()]);
    }
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headerValues(name).next().map(String::as_str)
    }
    /// Native header maps may come from adapters that retain mixed case. Read
    /// all field lines, including duplicates, rather than silently ignoring them.
    pub fn headerValues<'a>(&'a self, name: &str) -> impl Iterator<Item = &'a String> + use<'a> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .filter(move |(key, _)| key.eq_ignore_ascii_case(&name))
            .flat_map(|(_, values)| values.iter())
    }
    pub fn normalizeHeaders(&mut self) {
        self.parsedCookies.take();
        if self
            .headers
            .keys()
            .all(|k| !k.bytes().any(|b| b.is_ascii_uppercase()))
        {
            return;
        }
        let original = std::mem::take(&mut self.headers);
        for (key, values) in original {
            self.headers
                .entry(key.to_ascii_lowercase())
                .or_default()
                .extend(values);
        }
    }
}
#[derive(Clone, Default)]
pub struct HttpResponse {
    pub status: Option<u16>,
    pub headers: Headers,
    pub body: Option<Instance>,
    pub sent: bool,
    pub ended: bool,
}
pub type ResponseRef = Arc<Mutex<HttpResponse>>;
