use crate::injector::instance_wrapper::Instance;
pub use nest_common::contracts::http::*;
use std::sync::Arc;
use nest_common::interfaces::http::{HttpHandler, HttpServer};
use nest_common::contracts::middleware::Middleware;

pub(crate) fn parsePort(port: impl ToString) -> Result<u16, String> {
    let port = port.to_string();
    if !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid TCP port".into());
    }
    port.parse().map_err(|_| "invalid TCP port".into())
}

/// Borrows a live server. Overridden verb methods on a platform instance are
/// preserved, including the distinction between no path and an explicit "/".
pub struct HttpAdapter<'a, S: HttpServer + ?Sized> {
    instance: &'a S,
    server: Option<Instance>,
}
macro_rules! delegate_routes {
    ($($verb:ident),+ $(,)?) => {$(
        pub fn $verb(&self, path: Option<&str>, handler: HttpHandler) -> Result<(), String> {
            self.instance.$verb(path, handler)
        }
    )+};
}
impl<'a, S: HttpServer + ?Sized> HttpAdapter<'a, S> {
    pub fn new(instance: &'a S) -> Self { Self { instance, server: None } }
    pub fn getInstance(&self) -> &'a S { self.instance }
    pub fn setInstance(&mut self, instance: &'a S) { self.instance = instance; }
    /// Like setInstance, this changes the adapter handle only. Use
    /// HttpAdapterBinding to install the actual listener at bootstrap.
    pub fn setHttpServer(&mut self, server: Instance) -> &mut Self {
        self.server = Some(server);
        self
    }
    pub fn getHttpServer(&self) -> Option<Instance> {
        self.server.clone().or_else(|| self.instance.getHttpServer())
    }
    pub fn setOnRequestHook(&self, hook: Option<super::RequestHook>) {
        self.instance.setOnRequestHook(hook)
    }
    pub fn enableCorsWithPrefix(&self, options: nest_common::CorsOptions, prefix: Option<&str>)
        -> Result<(), String>
    {
        self.instance.enableCorsWithPrefix(options, prefix)
    }
    pub fn r#use(&self, middleware: Middleware) -> Result<(), String> {
        self.instance.r#use(middleware)
    }
    pub fn createMiddlewareFactory(&self, method: &str)
        -> Box<dyn Fn(&str, Middleware) -> Result<(), String> + '_>
    {
        self.instance.createMiddlewareFactory(method)
    }
    pub fn applyVersionFilter(&self, handler: Middleware, versions: Vec<Option<String>>,
        options: nest_common::VersioningOptions) -> Middleware
    {
        self.instance.applyVersionFilter(handler, versions, options)
    }
    pub fn registerSecurityHook(&self, hook: nest_common::interfaces::http::SecurityRequestHook)
        -> Result<(), String>
    {
        self.instance.registerSecurityHook(hook)
    }
    pub fn render<'b>(&'b self, response: &'b ResponseRef, view: &'b str, model: Instance)
        -> nest_common::interfaces::ApplicationFuture<'b, ()>
    {
        self.instance.render(response, view, model)
    }
    pub fn setCookie(&self, response: &ResponseRef, name: &str, value: &str,
        options: &nest_common::CookieSerializeOptions) -> Result<(), String>
    {
        self.instance.setCookie(response, name, value, options)
    }
    pub fn clearCookie(&self, response: &ResponseRef, name: &str,
        options: &nest_common::CookieSerializeOptions) -> Result<(), String>
    {
        self.instance.clearCookie(response, name, options)
    }
    delegate_routes!(
        get, post, head, delete, put, patch, propfind, proppatch, mkcol,
        copy, r#move, lock, unlock, all, search, query, options,
    );
    pub fn listen<'b>(&'b self, port: impl ToString, host: Option<&'b str>)
        -> nest_common::interfaces::ApplicationFuture<'b, std::net::SocketAddr>
    {
        match parsePort(port) {
            Ok(port) => self.instance.listen(port, host),
            Err(error) => Box::pin(async move { Err(error) }),
        }
    }
    pub async fn listenWithCallback(&self, port: impl ToString, host: Option<&str>,
        callback: impl FnOnce()) -> Result<std::net::SocketAddr, String> {
        let address = self.listen(port, host).await?;
        callback();
        Ok(address)
    }
    pub fn end(&self, response: &ResponseRef, message: Option<&str>) -> Result<(), String> {
        if let Some(message) = message {
            let mut res = response.lock().unwrap();
            if let Some(stream) = res.body.as_ref().and_then(|b| b.downcast_ref::<super::DeferredHttpBody>()) {
                if res.ended { return Err("stream already ended".into()); }
                if res.headers.keys().any(|key| key.eq_ignore_ascii_case("content-length")) {
                    return Err("cannot extend a response with committed Content-Length".into());
                }
                stream.endWith(message)?;
                res.ended = true;
                return Ok(());
            }
        }
        match message {
            Some(body) => self.instance.reply(response, Some(Arc::new(HttpValue::String(body.to_owned()))), None),
            None => self.instance.end(response),
        }
    }
}
impl<S: HttpServer + ?Sized> std::ops::Deref for HttpAdapter<'_, S> {
    type Target = S;
    fn deref(&self) -> &S { self.instance }
}
impl HttpAdapter<'_, crate::NestApplication> {
    pub fn useStaticAssets(&self, root: impl AsRef<std::path::Path>, options: super::StaticAssetsOptions)
        -> Result<(), String>
    {
        self.instance.useStaticAssets(root, options).map(|_| ())
    }
    pub fn useStaticAssetsWithOptions(&self, mount: super::StaticAssetsMount) -> Result<(), String> {
        self.useStaticAssets(mount.root, mount.options)
    }
    pub fn appendHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String> {
        self.instance.getHttpAdapter().appendHeader(response, name, value)
    }
    pub fn mapException(&self, error: crate::HttpError) -> crate::HttpError {
        self.instance.getHttpAdapter().mapException(error)
    }
    pub fn getHeader(&self, response: &ResponseRef, name: &str) -> Option<HttpValue> {
        let mut values = self.instance.getHttpAdapter().getHeader(response, name)?;
        if values.len() == 1 && !name.eq_ignore_ascii_case("set-cookie") {
            return values.pop().map(HttpValue::String);
        }
        Some(HttpValue::Array(values.into_iter().map(HttpValue::String).collect()))
    }
    /// Mount a fallback under one prefix. Excluded routes are exact patterns
    /// for all verbs, so a method miss reaches the same exception pipeline.
    pub fn setNotFoundHandler(
        &self,
        handler: Option<nest_common::interfaces::http::HttpFallback>,
        prefix: Option<&str>,
        excluded: &[crate::middleware::RouteInfo],
    ) -> Result<(), String> {
        use crate::middleware::{RouteInfo, utils::{CompiledRoute, compileExcludedPath}};
        let prefix = prefix.unwrap_or_default().trim_matches('/');
        if prefix.is_empty() {
            return self.instance.setNotFoundHandler(handler);
        }
        let Some(handler) = handler else {
            return self.instance.setMountedFallback(prefix.to_owned(), None);
        };
        let adapter = self.instance.getHttpAdapter();
        let matching = adapter.getRouteMatchingOptions();
        let path_options = adapter.getSecurityRouteMatchingOptions();
        let mount = CompiledRoute::new(RouteInfo::new(format!("/{prefix}"), None))?
            .withMatchingOptions(matching).withPathOptions(path_options);
        let exclusions = excluded.iter().map(|entry| {
            let path = format!("/{}", entry.path.trim_start_matches('/'));
            compileExcludedPath(RouteInfo::new(path, Some("ALL")))
                .map(|route| route.withMatchingOptions(matching).withPathOptions(path_options))
        }).collect::<Result<Vec<_>, String>>()?;
        self.instance.setMountedFallback(prefix.to_owned(), Some(Arc::new(move |request, response| {
            for route in std::iter::once(&mount).chain(exclusions.iter()) {
                match route.matches(&request) {
                    Ok(true) => return handler(request, response),
                    Ok(false) => continue,
                    Err(error) => return Box::pin(async move {
                        Err(nest_common::HttpError::new(400, error))
                    }),
                }
            }
            Box::pin(async { Ok(()) })
        })))
    }
    /// The Core exception pipeline covers both the prefix and root routes.
    pub fn setErrorHandler(
        &self,
        handler: Option<nest_common::interfaces::http::HttpErrorHandler>,
        _prefix: Option<&str>,
    ) -> Result<(), String> {
        self.instance.setErrorHandler(handler)
    }
    pub fn setViewEngine(&self, engine: impl Into<crate::ViewEngine>) -> Result<(), String> {
        self.instance.setViewEngine(engine).map(|_| ())
    }
    pub fn setLocal(&self, key: impl Into<String>, value: impl Into<serde_json::Value>) -> Result<(), String> {
        self.instance.setLocal(key, value).map(|_| ())
    }
    pub fn setBaseViewsDir(&self, dirs: impl Into<crate::ViewDirectories>) -> Result<(), String> {
        self.instance.setBaseViewsDir(dirs).map(|_| ())
    }
    pub fn setCookieSigner(&self, signer: Option<Arc<crate::helpers::cookies::cookie_signer::CookieSigner>>) {
        self.instance.getConfig().setCookieSigner(signer);
    }
}
/// An adapter and its optional native server, mutable until NestFactory
/// publishes them to DI. A running router never observes a half-swapped pair.
pub struct HttpAdapterBinding {
    pub(crate) instance: Arc<dyn AbstractHttpAdapter>,
    pub(crate) server: Option<Arc<super::http_server::ServerControl>>,
}
impl Default for HttpAdapterBinding {
    fn default() -> Self { Self::new(crate::NestFactory::createHttpAdapter()) }
}
impl HttpAdapterBinding {
    pub fn new(instance: Arc<dyn AbstractHttpAdapter>) -> Self {
        Self { instance, server: None }
    }
    pub fn setInstance(&mut self, instance: Arc<dyn AbstractHttpAdapter>) -> &mut Self {
        self.instance = instance;
        self
    }
    pub fn getInstance(&self) -> Arc<dyn AbstractHttpAdapter> { self.instance.clone() }
    pub fn setHttpServer(&mut self, server: super::http_server::ServerControl) -> &mut Self {
        self.server = Some(Arc::new(server));
        self
    }
    pub fn getHttpServer(&self) -> Option<Instance> {
        self.server.clone().map(|value| value as Instance).or_else(|| self.instance.getHttpServer())
    }
}
/// Native typed transport contract. A real HTTP server adapter is separate from core.
pub type StreamFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>;
/// Address requested from a platform-owned listener. TLS material and options
/// are deliberately owned by the adapter, never interpreted by Core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HttpListenTarget {
    Tcp { host: String, port: u16 },
    Ipc(String),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HttpBoundAddress {
    Tcp(std::net::SocketAddr),
    Ipc(String),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpListenerInfo {
    pub address: HttpBoundAddress,
    pub secure: bool,
}
pub type HttpDispatchFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<HttpResponse, String>> + Send>>;
pub type HttpDispatch = Arc<dyn Fn(HttpRequest) -> HttpDispatchFuture + Send + Sync>;

/// Forward platform-generated misses and errors through the application's Core filters.
#[derive(Clone)]
pub struct HttpRouterHooks {
    pub globalPrefix: String,
    pub excludedRoutes: Vec<crate::middleware::RouteInfo>,
    pub notFound: crate::router::router_proxy::ProxiedCallback,
    pub onError: crate::router::router_proxy::ProxiedExceptionCallback,
}
pub type HttpListenFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<HttpListenerInfo, String>> + Send>>;
/// The adapter and Core must agree on literal-path matching and registration
/// order. Default matches the native Core dispatcher.
pub use nest_common::interfaces::http::{
    HttpRouteMatchingOptions, HttpSecurityRouteMatchingOptions,
};
/// A platform-owned server supplies a listener and dispatches parsed requests
/// through the Core middleware/router/DI pipeline. It owns TLS/IPC and wire I/O.
pub trait AbstractHttpAdapter: Send + Sync {
    /// Canonicalize the request once, before security checks, middleware and routing.
    fn prepareRequest(&self, _request: &mut HttpRequest) -> Result<(), String> { Ok(()) }

    /// Transport capability: a memory adapter must not pretend to bind a TCP socket.
    fn supportsNetworkTransport(&self) -> bool {
        false
    }
    /// Opt in to adapter-owned server lifecycle, instead of the native Hyper TCP loop.
    fn ownsHttpServer(&self) -> bool {
        false
    }
    /// False for routers that select by specificity and reject duplicate routes.
    fn isRouteOrderSensitive(&self) -> bool {
        true
    }
    /// Only opt in when routing on the unchanged target, with no second
    /// decoding or normalization of path delimiters. Does not affect CSRF.
    fn matchesRawMiddlewareTarget(&self) -> bool {
        false
    }
    fn getRouteMatchingOptions(&self) -> HttpRouteMatchingOptions {
        Default::default()
    }
    /// Native Core accepts an optional trailing slash. Platform drivers with
    /// stricter routing may opt out; report parameter limits where applicable.
    fn getSecurityRouteMatchingOptions(&self) -> HttpSecurityRouteMatchingOptions {
        HttpSecurityRouteMatchingOptions {
            ignoreTrailingSlash: true,
            maxParamLength: None,
        }
    }
    /// On error the driver releases any partially bound resource. On success it
    /// retains dispatch until beforeClose()/close(). Core owns the startup task.
    fn listenHttp(
        &self,
        _target: HttpListenTarget,
        _options: super::HttpServerOptions,
        _dispatch: HttpDispatch,
    ) -> HttpListenFuture {
        Box::pin(async { Err("adapter-owned listener is not supported".into()) })
    }
    /// The same listener contract with application-local wire instrumentation.
    /// Older platform adapters can implement listenHttp alone. Drivers that
    /// report wire events use the supplied observer, not Core response hooks.
    fn listenHttpWithHooks(
        &self,
        target: HttpListenTarget,
        options: super::HttpServerOptions,
        dispatch: HttpDispatch,
        _hooks: super::HttpWireHooks,
    ) -> HttpListenFuture {
        self.listenHttp(target, options, dispatch)
    }
    /// Called after graph creation, before app.init(). Core allocates the
    /// listener control for native transports. Platform-owned drivers can
    /// prepare their own handle here without listening yet.
    fn initHttpServer(&self, _options: &nest_common::NestApplicationOptions) {}
    /// Platform parsers may install their middleware here. The native parser
    /// reads the application registry when a connection is dispatched.
    fn registerParserMiddleware(&self, _prefix: &str, _rawBody: bool) -> Result<(), String> {
        Ok(())
    }
    /// Optional platform-native server handle, e.g. a TLS/IPC listener.
    fn underlyingServer(&self) -> Option<Instance> {
        None
    }
    fn getHttpServer(&self) -> Option<Instance> {
        self.underlyingServer()
    }
    /// Route snapshots may be registered again. Overrides must be idempotent.
    fn normalizePath(&self, path: &str) -> String {
        path.to_owned()
    }
    /// Publish the immutable resolved route table to the adapter. The Core
    /// dispatcher remains the authority for guards, DI, filters and middleware.
    /// Implementations must publish atomically and must not re-enter Core route registration.
    fn registerResolvedRoutes(
        &self,
        _routes: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
    ) -> Result<(), String> {
        Ok(())
    }
    /// Publish routes and fallbacks as one configuration. Adapters that send
    /// every request through HttpDispatch can use the default implementation.
    fn registerResolvedRoutesWithHooks(
        &self,
        routes: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
        _hooks: &HttpRouterHooks,
    ) -> Result<(), String> {
        self.registerResolvedRoutes(routes)
    }
    /// A deferred streaming transport retains the DI scope until its response is consumed.
    fn retainRequestContext(&self, response: &HttpResponse, context: &crate::ContextId) {
        if let Some(body) = response
            .body
            .as_ref()
            .and_then(|body| body.downcast_ref::<super::DeferredHttpBody>())
        {
            body.retain(context);
        }
    }
    fn retainRequestLifetime(&self, response: &HttpResponse, lifetime: RequestLifetime) {
        if let Some(body) = response
            .body
            .as_ref()
            .and_then(|body| body.downcast_ref::<super::DeferredHttpBody>())
        {
            body.retainLifetime(lifetime);
        }
    }
    /// Idempotent setup called during factory bootstrap and application init.
    fn init(&self) -> StreamFuture {
        Box::pin(async { Ok(()) })
    }
    /// Platform-specific lifecycle. An adapter-owned server stops accepting new
    /// requests and drains/cancels outstanding dispatches before DI destruction.
    /// The default stateless adapter owns no resource.
    fn beforeClose(&self) -> StreamFuture {
        Box::pin(async { Ok(()) })
    }
    fn close(&self) -> StreamFuture {
        Box::pin(async { Ok(()) })
    }
    /// The native Core dispatch pipeline implements an ordered security hook.
    /// Adapters bypassing that pipeline must opt out unless they preserve it.
    fn supportsSecurityHook(&self) -> bool {
        true
    }
    /// Disable a platform-generated header before any middleware can send a response.
    /// Native Core does not generate this header. External platforms may override.
    fn disablePoweredBy(&self) -> Result<(), String> {
        Ok(())
    }
    fn removeHeader(&self, response: &ResponseRef, name: &str) -> Result<(), String> {
        response
            .lock()
            .unwrap()
            .headers
            .retain(|key, _| !key.eq_ignore_ascii_case(name));
        Ok(())
    }
    fn getType(&self) -> &'static str {
        "custom"
    }
    /// Map platform-specific errors before entering the core exception filter chain.
    fn mapException(
        &self,
        error: crate::exceptions::base_exception_filter::HttpError,
    ) -> crate::exceptions::base_exception_filter::HttpError {
        error
    }

    fn stream(
        &self,
        response: ResponseRef,
        body: crate::router::streaming_body::Readable,
        status: Option<u16>,
    ) -> StreamFuture;
    fn reply(
        &self,
        response: &ResponseRef,
        body: Option<Instance>,
        status: Option<u16>,
    ) -> Result<(), String>;
    fn status(&self, response: &ResponseRef, status: u16) -> Result<(), String>;
    fn end(&self, response: &ResponseRef) -> Result<(), String>;
    fn redirect(&self, response: &ResponseRef, status: u16, url: &str) -> Result<(), String>;
    fn getHeader(&self, response: &ResponseRef, name: &str) -> Option<Vec<String>> {
        let response = response.lock().unwrap();
        let values = response
            .headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
            .flat_map(|(_, values)| values.iter().cloned())
            .collect::<Vec<_>>();
        (!values.is_empty()).then_some(values)
    }
    fn setHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String>;
    fn appendHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String>;
    /// The signer is passed per application rather than stored on a potentially shared adapter.
    fn setCookie(
        &self,
        response: &ResponseRef,
        name: &str,
        value: &str,
        options: &crate::helpers::cookies::serialize_cookie::CookieSerializeOptions,
        signer: Option<&crate::helpers::cookies::cookie_signer::CookieSigner>,
    ) -> Result<(), String> {
        let value = if options.signed {
            signer
                .ok_or_else(|| {
                    format!("Cannot sign cookie \"{name}\": no cookie secret is configured. Pass \"cookies: {{ secret }}\" to NestFactory.create().")
                })?
                .sign(value)?
        } else {
            value.to_owned()
        };
        let header =
            crate::helpers::cookies::serialize_cookie::serializeCookie(name, &value, options)?;
        self.appendHeader(response, "set-cookie", &header)
    }
    fn clearCookie(
        &self,
        response: &ResponseRef,
        name: &str,
        options: &crate::helpers::cookies::serialize_cookie::CookieSerializeOptions,
    ) -> Result<(), String> {
        let mut options = options.clone();
        options.maxAge = Some(0);
        options.expires = Some(0);
        let header = crate::helpers::cookies::serialize_cookie::serializeCookie(name, "", &options)?;
        self.appendHeader(response, "set-cookie", &header)
    }
    fn isHeadersSent(&self, response: &ResponseRef) -> bool;
    fn getRequestMethod(&self, request: &HttpRequest) -> String {
        request.method.clone()
    }
    fn getRequestUrl(&self, request: &HttpRequest) -> String {
        request.path.clone()
    }
    fn getRequestHostname(&self, request: &HttpRequest) -> Option<String> {
        requestHostnameFromRequest(request)
    }
}
/// Host-based routing requires a single, valid authority. Never choose a
/// particular field line when an adapter supplies contradictory duplicates.
pub(crate) fn requestHostnameFromRequest(request: &HttpRequest) -> Option<String> {
    let mut hosts = request.headerValues("host");
    let host = hosts.next();
    if hosts.next().is_some() {
        return None;
    }
    let mut authorities = request.headerValues(":authority");
    let authority = authorities.next();
    if authorities.next().is_some() {
        return None;
    }
    match (host, authority) {
        (Some(h), Some(a)) if !h.eq_ignore_ascii_case(a) => None,
        (Some(h), _) => requestHostname(h),
        (None, Some(a)) => requestHostname(a),
        _ => None,
    }
}
/// Strip the optional port from a valid HTTP Host authority. Reject userinfo,
/// malformed bracketed IPv6 and ambiguous/malformed ports.
pub(crate) fn requestHostname(authority: &str) -> Option<String> {
    if authority.is_empty()
        || authority
            .bytes()
            .any(|b| !b.is_ascii_graphic() || b"@%/?#\\,*".contains(&b))
    {
        return None;
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let (address, suffix) = rest.split_once(']')?;
        let ip = address.parse::<std::net::Ipv6Addr>().ok()?;
        if !suffix.is_empty() {
            let port = suffix.strip_prefix(':')?;
            if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            port.parse::<u16>().ok()?;
        }
        return Some(format!("[{ip}]"));
    }
    let (name, port) = authority
        .split_once(':')
        .map_or((authority, None), |(name, port)| (name, Some(port)));
    if name.is_empty()
        || name.contains(['[', ']'])
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
    {
        return None;
    }
    if let Some(port) = port {
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        port.parse::<u16>().ok()?;
    }
    Some(name.to_owned())
}
/// In-process response transport used to exercise core without sockets.
#[derive(Default)]
pub struct MemoryHttpAdapter;
fn valid_status(status: u16) -> Result<(), String> {
    if (100..=599).contains(&status) {
        Ok(())
    } else {
        Err("invalid HTTP status".into())
    }
}
fn valid_header(name: &str, value: &str) -> Result<(), String> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        || value.bytes().any(|b| b == 127 || (b < 32 && b != 9))
    {
        Err("invalid HTTP header".into())
    } else {
        Ok(())
    }
}
impl AbstractHttpAdapter for MemoryHttpAdapter {
    fn getType(&self) -> &'static str {
        "memory"
    }
    fn stream(
        &self,
        response: ResponseRef,
        mut body: crate::router::streaming_body::Readable,
        status: Option<u16>,
    ) -> StreamFuture {
        Box::pin(async move {
            let code = status.or(response.lock().unwrap().status).unwrap_or(200);
            valid_status(code)?;
            if (100..200).contains(&code) || code == 204 || code == 205 || code == 304 {
                return MemoryHttpAdapter.reply(&response, None, Some(code));
            }
            {
                let mut r = response.lock().unwrap();
                if r.sent {
                    return Err("headers already sent".into());
                }
                r.status = Some(code);
                r.sent = true;
            }
            // In-memory transport deliberately bounded; production socket adapters write incrementally.
            const MAX_BYTES: usize = 4 * 1024 * 1024;
            let mut buffer = Vec::new();
            let expected = body.length();
            let result = loop {
                match body.next().await {
                    Ok(Some(chunk)) => {
                        if chunk.len() > MAX_BYTES.saturating_sub(buffer.len()) {
                            break Err("in-process stream capacity exceeded".into());
                        }
                        if expected.is_some_and(|n| {
                            (buffer.len() as u64).saturating_add(chunk.len() as u64) > n
                        }) {
                            break Err("stream exceeded declared content length".into());
                        }
                        buffer.extend(chunk)
                    }
                    Ok(None) => {
                        break if expected.is_some_and(|n| n != buffer.len() as u64) {
                            Err("stream ended before declared content length".into())
                        } else {
                            Ok(())
                        };
                    }
                    Err(e) => break Err(e),
                }
            };
            let mut r = response.lock().unwrap();
            r.body = Some(Arc::new(HttpValue::Bytes(buffer)));
            r.ended = true;
            result
        })
    }
    fn reply(
        &self,
        response: &ResponseRef,
        body: Option<Instance>,
        status: Option<u16>,
    ) -> Result<(), String> {
        let mut res = response.lock().unwrap();
        if res.sent {
            return Err("headers already sent".into());
        }
        let code = status.or(res.status).unwrap_or(200);
        valid_status(code)?;
        res.status = Some(code);
        let suppress = (100..200).contains(&code) || code == 204 || code == 205 || code == 304;
        let old_body = res.body.take();
        let discarded = if suppress {
            body
        } else {
            res.body = body;
            None
        };
        res.sent = true;
        res.ended = true;
        drop(res);
        drop(old_body);
        drop(discarded);
        Ok(())
    }
    fn status(&self, response: &ResponseRef, status: u16) -> Result<(), String> {
        valid_status(status)?;
        let mut r = response.lock().unwrap();
        if r.sent {
            return Err("headers already sent".into());
        }
        r.status = Some(status);
        Ok(())
    }
    fn end(&self, response: &ResponseRef) -> Result<(), String> {
        let mut r = response.lock().unwrap();
        if r.status.is_none() {
            r.status = Some(200)
        }
        r.sent = true;
        r.ended = true;
        Ok(())
    }
    fn redirect(&self, response: &ResponseRef, status: u16, url: &str) -> Result<(), String> {
        valid_status(status)?;
        valid_header("location", url)?;
        let old_body = {
            let mut res = response.lock().unwrap();
            if res.sent {
                return Err("headers already sent".into());
            }
            res.headers.retain(|name, _| !name.eq_ignore_ascii_case("location"));
            res.headers.insert("location".into(), vec![url.into()]);
            res.status = Some(status);
            res.sent = true;
            res.ended = true;
            res.body.take()
        };
        // Instance may own a user Drop implementation re-entering this adapter.
        drop(old_body);
        Ok(())
    }
    fn setHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String> {
        valid_header(name, value)?;
        let mut r = response.lock().unwrap();
        if r.sent {
            return Err("headers already sent".into());
        }
        r.headers.retain(|key, _| !key.eq_ignore_ascii_case(name));
        r.headers
            .insert(name.to_ascii_lowercase(), vec![value.into()]);
        Ok(())
    }
    fn appendHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String> {
        valid_header(name, value)?;
        let mut r = response.lock().unwrap();
        if r.sent {
            return Err("headers already sent".into());
        }
        if let Some((_, values)) = r.headers.iter_mut().find(|(key, _)| key.eq_ignore_ascii_case(name)) {
            values.push(value.into());
        } else {
            r.headers.insert(name.to_ascii_lowercase(), vec![value.into()]);
        }
        Ok(())
    }
    fn isHeadersSent(&self, response: &ResponseRef) -> bool {
        response.lock().unwrap().sent
    }
}

pub(crate) struct HttpServerRef<'a>(pub &'a dyn AbstractHttpAdapter);
impl nest_common::interfaces::http::HttpResponseWriter for HttpServerRef<'_> {
    fn reply(
        &self,
        response: &ResponseRef,
        body: Option<Instance>,
        status: Option<u16>,
    ) -> Result<(), String> {
        self.0.reply(response, body, status)
    }
    fn end(&self, response: &ResponseRef) -> Result<(), String> {
        self.0.end(response)
    }
    fn isHeadersSent(&self, response: &ResponseRef) -> bool {
        self.0.isHeadersSent(response)
    }
}
