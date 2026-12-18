use crate::{
    adapters::{AbstractHttpAdapter, HttpRequest, HttpResponse, ResponseRef},
    application_config::ApplicationConfig,
    exceptions::base_exception_filter::HttpError,
    helpers::context_id_factory::{ContextIdFactory, RequestContext},
    middleware::{
        builder::{MiddlewareConfiguration, MiddlewareNext},
        middleware_module::MiddlewareModule,
    },
    nest_application_context::NestApplicationContext,
    router::{
        interfaces::resolved_route_interface::ResolvedRoute,
        router_execution_context::RouterExecutionContext, routes_resolver::RoutesResolver,
    },
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
/// None means the optional package is absent. A broken installed module
/// returns Err and prevents the application from reporting readiness.
pub type OptionalModuleLoader<T> = Arc<dyn Fn() ->
    futures_util::future::BoxFuture<'static, Result<Option<Arc<T>>, String>> + Send + Sync>;
pub trait NativeMicroservicesModule: Send + Sync {
    fn register(&self, context: NestApplicationContext, options: Arc<nest_common::NestApplicationOptions>)
        -> crate::adapters::StreamFuture;
    fn setupClients(&self, context: NestApplicationContext) -> crate::adapters::StreamFuture;
    fn close(&self) -> crate::adapters::StreamFuture;
}
#[derive(Clone, Default)]
pub struct NativeModuleLoaders {
    pub socket: Option<OptionalModuleLoader<dyn crate::NativeWebSocketAdapter>>,
    pub microservices: Option<OptionalModuleLoader<dyn NativeMicroservicesModule>>,
}
#[derive(Default)]
struct LoadedModules {
    loaders: NativeModuleLoaders,
    preload: Option<Arc<dyn Fn() -> crate::adapters::StreamFuture + Send + Sync>>,
    preloaded: tokio::sync::OnceCell<()>,
    socket: tokio::sync::OnceCell<Option<Arc<dyn crate::NativeWebSocketAdapter>>>,
    microservices: tokio::sync::OnceCell<Option<Arc<dyn NativeMicroservicesModule>>>,
    registered: tokio::sync::OnceCell<Result<(), String>>,
}
enum CorsRegistration {
    Policy(crate::security::cors::CorsPolicy),
    Delegate(nest_common::CorsOptionsDelegate),
}
#[derive(Default)]
struct RouterState {
    manual: Vec<ResolvedRoute>,
    discovered: Option<(Vec<ResolvedRoute>, crate::HttpRouterHooks)>,
    adapterInitialized: bool,
    routerHooksRegistered: bool,
    optionsApplied: bool,
    securityFrozen: bool,
    securityHook: Option<Arc<crate::security::http_security_hook::HttpSecurityHook>>,
    securityHeadersEnabled: bool,
    csrfEnabled: bool,
    parserBoundary: Option<usize>,
    wsAdapter: Option<Arc<dyn crate::NativeWebSocketAdapter>>,
    wsRegistered: bool,
    wsAccepted: bool,
    wsRegistrationError: Option<String>,
    wsCloseResult: Option<Result<(), String>>,
    externalListener: Option<crate::HttpListenerInfo>,
    directEnhancerSequence: u64,
    adapterBeforeClosed: Option<Result<(), String>>,
    adapterClosed: Option<Result<(), String>>,
}
#[derive(Clone)]
pub struct NestApplication {
    context: NestApplicationContext,
    modules: Arc<LoadedModules>,
    appOptions: Arc<nest_common::NestApplicationOptions>,
    adapter: Arc<dyn AbstractHttpAdapter>,
    routes: Arc<RoutesResolver>,
    middleware: Arc<MiddlewareModule>,
    routerState: Arc<Mutex<RouterState>>,
    server: Arc<crate::adapters::http_server::ServerControl>,
    // Dispatch clones must be able to query the real listener without
    // keeping its accept loop alive after the owning application is dropped.
    dispatchServer: Option<std::sync::Weak<crate::adapters::http_server::ServerControl>>,
    hooks: Arc<crate::adapters::http_hooks::HttpHooks>,
    cors: Arc<std::sync::RwLock<Vec<Arc<CorsRegistration>>>>,
    platformServer: Option<nest_common::Instance>,
    bodyParser: Arc<crate::adapters::body_parser::BodyParserRegistry>,
    initLock: Arc<tokio::sync::Mutex<()>>,
    closeFlight: crate::nest_application_context::ShutdownFlight,
    externalListenLock: Arc<tokio::sync::Mutex<()>>,
    externalDispatch: Arc<Mutex<Option<Arc<NestApplication>>>>,
    transports: Arc<crate::interfaces::native_transport_interface::TransportRegistry>,
}
// Inherent application methods win. Adapter-only methods are forwarded to
// the same adapter registered with DI, without a second dispatch table.
impl std::ops::Deref for NestApplication {
    type Target = dyn AbstractHttpAdapter;
    fn deref(&self) -> &Self::Target { self.adapter.as_ref() }
}
impl NestApplication {
    /// Native packages are linked at compile time. A dynamically supplied
    /// driver can request early loading without starting its transport.
    pub async fn preloadLazyPackages(
        &self,
        loader: Option<Arc<dyn Fn() -> crate::adapters::StreamFuture + Send + Sync>>,
    ) {
        if let Some(load) = loader {
            let _ = self.modules.preloaded.get_or_try_init(|| async {
                crate::helpers::rethrow::invoke_callback(|| load()).await?
            }).await;
        }
    }
    async fn loadSocketModule(&self) -> Result<(), String> {
        if self.getConfig().getIoAdapter().is_some() { return Ok(()); }
        let Some(load) = &self.modules.loaders.socket else { return Ok(()) };
        self.modules.socket.get_or_try_init(|| async {
            crate::helpers::rethrow::invoke_callback(|| load()).await?
        }).await?;
        Ok(())
    }
    async fn loadMicroservicesModule(&self) -> Result<(), String> {
        let Some(load) = &self.modules.loaders.microservices else { return Ok(()) };
        let module = self.modules.microservices.get_or_try_init(|| async {
            crate::helpers::rethrow::invoke_callback(|| load()).await?
        }).await?;
        if module.is_some() && let Some(preload) = &self.modules.preload {
            self.modules.preloaded.get_or_try_init(|| async {
                crate::helpers::rethrow::invoke_callback(|| preload()).await?
            }).await?;
        }
        Ok(())
    }
    async fn registerModules(&self) -> Result<(), String> {
        self.register_ws_inner().await?;
        let Some(Some(module)) = self.modules.microservices.get() else { return Ok(()) };
        self.modules.registered.get_or_init(|| async {
            crate::helpers::rethrow::invoke_callback(|| {
                module.register(self.context.clone(), self.appOptions.clone())
            }).await??;
            crate::helpers::rethrow::invoke_callback(|| module.setupClients(self.context.clone())).await?
        }).await.clone()
    }
    pub fn new(context: NestApplicationContext, adapter: Arc<dyn AbstractHttpAdapter>) -> Self {
        Self::newWithOptions(context, adapter, Default::default(), None, Default::default(), None)
    }
    pub(crate) fn newWithOptions(
        context: NestApplicationContext,
        adapter: Arc<dyn AbstractHttpAdapter>,
        mut appOptions: nest_common::NestApplicationOptions,
        server: Option<Arc<crate::adapters::http_server::ServerControl>>,
        loaders: NativeModuleLoaders,
        preload: Option<Arc<dyn Fn() -> crate::adapters::StreamFuture + Send + Sync>>,
    ) -> Self {
        let options = context.container().contextOptions();
        appOptions.context = nest_common::interfaces::NestApplicationContextOptions {
            logger: options.logger.clone(),
            snapshot: options.snapshot,
            abortOnError: context.abortOnError,
        };
        let config = context.container().applicationConfig();
        if appOptions.routeConflictPolicy.is_some() {
            config.setRouteConflictPolicy(appOptions.routeConflictPolicy);
        }
        if appOptions.routeResolutionStrategy.is_some() {
            config.setRouteResolutionStrategy(appOptions.routeResolutionStrategy);
        }
        let bodyParser = Arc::new(crate::adapters::body_parser::BodyParserRegistry::default());
        bodyParser.configure(crate::adapters::HttpBodyParserOptions {
            enabled: appOptions.bodyParser,
            rawBody: appOptions.rawBody,
        });
        let logger_container = Arc::downgrade(context.container());
        let routes = Arc::new(
            RoutesResolver::new(context.container().applicationConfig(), adapter.clone())
                .withExceptionLogger(Arc::new(move |message| {
                    if let Some(container) = logger_container.upgrade() {
                        container.logger().log(message);
                    }
                })),
        );
        let middleware = Arc::new(MiddlewareModule::forContainer(context.container()));
        let mut app = Self {
            context,
            modules: Arc::new(LoadedModules { loaders, preload, ..Default::default() }),
            platformServer: None,
            appOptions: Arc::new(appOptions),
            adapter,
            routes,
            middleware,
            routerState: Arc::new(Mutex::new(RouterState::default())),
            server: server.unwrap_or_default(),
            dispatchServer: None,
            hooks: Arc::new(Default::default()),
            cors: Arc::new(Default::default()),
            bodyParser,
            initLock: Arc::new(tokio::sync::Mutex::new(())),
            closeFlight: Default::default(),
            externalListenLock: Arc::new(tokio::sync::Mutex::new(())),
            externalDispatch: Arc::new(Mutex::new(None)),
            transports: Arc::new(Default::default()),
        };
        app.registerHttpServer();
        app
    }
    fn registerHttpServer(&mut self) {
        self.platformServer = self.createServer();
    }
    fn createServer(&self) -> Option<crate::injector::instance_wrapper::Instance> {
        self.adapter.initHttpServer(&self.appOptions);
        self.adapter.getHttpServer()
    }
    pub fn applyOptions(&self) -> Result<(), String> {
        use nest_common::CorsSetting;
        match &self.appOptions.cors {
            CorsSetting::Disabled => Ok(()),
            CorsSetting::Enabled => self.enableCors(Default::default()),
            CorsSetting::Options(options) => self.enableCors(options.clone()),
            CorsSetting::Delegate(delegate) => self.enableCorsWithDelegate(delegate.clone()),
        }
    }
    pub fn r#use(&self, middleware: crate::middleware::builder::Middleware) -> Result<&Self, String> {
        self.httpAdapter().r#use(middleware)?;
        Ok(self)
    }
    /// Path-scoped middleware is ordered with global middleware, including
    /// requests that end in 404. Decorate only the user handler.
    pub fn useAt(&self, path: &str, middleware: crate::middleware::builder::Middleware)
        -> Result<&Self, String>
    {
        self.context.assertOpen()?;
        let path = format!("/{}", path.trim_matches('/'));
        if path == "/" { return self.r#use(middleware); }
        let route = crate::middleware::utils::CompiledRoute::new(
            crate::middleware::RouteInfo::new(path, None),
        )?.withMatchingOptions(self.adapter.getRouteMatchingOptions())
          .withPathOptions(self.adapter.getSecurityRouteMatchingOptions());
        let handler = self.decorateDirect(middleware);
        let _state = self.routerState.lock().unwrap();
        self.middleware.useMiddleware(vec![Arc::new(move |request, response, next| {
            match route.mountedRequest(&request) {
                Ok(Some(mounted)) => handler(Arc::new(mounted), response, next),
                Ok(None) => next(),
                Err(error) => Box::pin(async move { Err(HttpError::new(400, error)) }),
            }
        })]);
        Ok(self)
    }
    /// Application-scoped HTTP middleware, including requests that end in 404.
    pub fn useMiddleware(
        &self,
        middleware: Vec<crate::middleware::builder::Middleware>,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        let middleware = middleware
            .into_iter()
            .map(|value| self.decorateDirect(value))
            .collect();
        let _state = self.routerState.lock().unwrap();
        self.middleware.useMiddleware(middleware);
        Ok(())
    }
    /// Serve files from an explicitly configured, trusted filesystem root.
    /// Missing assets fall through the normal middleware/route pipeline.
    pub fn useStaticAssets(
        &self,
        root: impl AsRef<std::path::Path>,
        options: crate::adapters::StaticAssetsOptions,
    ) -> Result<&Self, String> {
        self.context.assertOpen()?;
        let middleware = crate::adapters::static_assets::middleware(
            root.as_ref(),
            options,
            self.adapter.clone(),
        )?;
        self.useMiddleware(vec![middleware])?;
        Ok(self)
    }
    pub fn useStaticAssetsWithOptions(&self, mount: crate::adapters::StaticAssetsMount) -> Result<&Self, String> {
        self.useStaticAssets(mount.root, mount.options)
    }
    /// Serve static assets and render the SPA index once the normal router misses.
    pub fn useStaticAssetsWithFallback(
        &self,
        root: impl AsRef<std::path::Path>,
        assets: crate::adapters::StaticAssetsOptions,
        fallback: crate::adapters::StaticAssetsFallbackOptions,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        let (middleware, fallback) = crate::adapters::static_assets::middleware_with_fallback(
            root.as_ref(),
            assets,
            fallback,
            self.adapter.clone(),
        )?;
        self.useMiddleware(vec![middleware])?;
        self.routes
            .addNotFoundFallback(self.decorateDirect(fallback));
        Ok(())
    }
    pub fn enableCors(&self, options: crate::security::cors::CorsOptions) -> Result<(), String> {
        self.installCors(CorsRegistration::Policy(crate::security::cors::CorsPolicy::new(options)?))
    }
    pub fn enableCorsWithDelegate(&self, delegate: nest_common::CorsOptionsDelegate) -> Result<(), String> {
        self.installCors(CorsRegistration::Delegate(delegate))
    }
    fn installCors(&self, registration: CorsRegistration) -> Result<(), String> {
        self.context.assertOpen()?;
        let policy = Arc::new(registration);
        let _state = self.routerState.lock().unwrap();
        self.cors.write().unwrap().push(policy.clone());
        let policy = Arc::downgrade(&policy);
        let adapter = self.adapter.clone();
        self.middleware
            .useMiddleware(vec![Arc::new(move |request, response, next| {
                let policy = policy.upgrade();
                let adapter = adapter.clone();
                Box::pin(async move {
                    let Some(registration) = policy else { return next().await };
                    let dynamic;
                    let selected = match registration.as_ref() {
                        CorsRegistration::Policy(policy) => policy,
                        CorsRegistration::Delegate(delegate) => {
                            let options = delegate(&request).map_err(HttpError::Unknown)?;
                            dynamic = crate::security::cors::CorsPolicy::new(options)
                                .map_err(HttpError::Unknown)?;
                            &dynamic
                        }
                    };
                    if let Some(status) = selected.apply(adapter.as_ref(), &request, &response)? {
                        return adapter
                            .reply(&response, None, Some(status))
                            .map_err(HttpError::Unknown);
                    }
                    next().await
                })
            })]);
        Ok(())
    }
    pub fn disableCors(&self) {
        let previous = std::mem::take(&mut *self.cors.write().unwrap());
        drop(previous);
    }
    pub fn useBodyParser(
        &self,
        options: crate::adapters::HttpBodyParserOptions,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bodyParser.configure(options);
        Ok(())
    }
    /// Register a parser at this middleware position. Raw bytes follow the
    /// application rawBody setting, including when default parsing is disabled.
    pub fn useBodyParserFor(&self, kind: crate::adapters::BodyParserType,
        media: Option<&str>, limit: Option<usize>) -> Result<&Self, String> {
        self.context.assertOpen()?;
        let _state = self.routerState.lock().unwrap();
        self.bodyParser.mount(media.unwrap_or(kind.mediaType()), crate::adapters::body_parser::ParserMount {
            kind, limit, boundary: self.middleware.globalCount(),
        })?;
        Ok(self)
    }
    pub fn registerParserMiddleware(&self) -> Result<(), String> {
        self.context.assertOpen()?;
        let options = self.getBodyParserOptions();
        if options.enabled {
            self.adapter.registerParserMiddleware(&self.getConfig().getGlobalPrefix(), options.rawBody)?;
        }
        let mut state = self.routerState.lock().unwrap();
        state.parserBoundary.get_or_insert_with(|| self.middleware.globalCount());
        Ok(())
    }
    pub fn getBodyParserOptions(&self) -> crate::adapters::HttpBodyParserOptions {
        self.bodyParser.options()
    }
    /// Register an exact media type, including application-specific +json formats.
    /// Custom decoders override the built-in parser for that type.
    pub fn registerBodyDecoder(
        &self,
        media_type: &str,
        decoder: crate::adapters::HttpBodyDecoder,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bodyParser.register(media_type, decoder)
    }
    pub fn removeBodyDecoder(&self, media_type: &str) -> Result<bool, String> {
        self.context.assertOpen()?;
        self.bodyParser.remove(media_type)
    }
    pub(crate) fn bodyParserSnapshot(&self) -> crate::adapters::body_parser::BodyParserSnapshot {
        self.bodyParser.snapshot()
    }
    /// Explicit opt-in; multipart uploads use bounded memory unless storage is configured.
    pub fn enableMultipart(
        &self,
        options: Option<crate::adapters::MultipartOptions>,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bodyParser.multipart(options)
    }
    /// Optional path/field-specific storage selector. Use enableMultipart first.
    /// None restores bounded memory storage; permanent persistence is application-owned.
    pub fn setUploadStorage(
        &self,
        selector: Option<crate::adapters::UploadStorageSelector>,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bodyParser.uploadStorage(selector);
        Ok(())
    }
    /// Opt-in incremental multipart storage. Set rawBody=false to stream directly
    /// from the socket. RawBody/custom decoders/compressed requests retain
    /// their bounded buffered wire-body path.
    pub fn setStreamingUploadStorage(
        &self,
        selector: Option<crate::adapters::StreamingUploadStorageSelector>,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bodyParser.streamingUploadStorage(selector);
        Ok(())
    }
    pub fn enableRequestDecompression(
        &self,
        options: Option<crate::adapters::DecompressionOptions>,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bodyParser.decompression(options)
    }
    /// Opt-in gzip of bounded, non-streaming textual responses. Avoid enabling on
    /// responses that mix secrets and attacker-controlled text (compression side channels).
    pub fn enableCompression(
        &self,
        options: Option<crate::adapters::CompressionOptions>,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bodyParser.compression(options)
    }
    pub fn setOnRequestHook(&self, hook: Option<crate::adapters::RequestHook>) {
        self.hooks.set_request(hook);
    }
    pub fn setOnRouteTriggered(&self, hook: Option<crate::adapters::RouteTriggeredHook>) {
        self.hooks.set_route(hook);
    }
    pub fn getOnRouteTriggered(&self) -> Option<crate::adapters::RouteTriggeredHook> {
        self.hooks.snapshot().route
    }
    pub fn setOnResponsePrepared(&self, hook: Option<crate::adapters::ResponsePreparedHook>) {
        self.hooks.set_response(hook);
    }
    pub fn setOnResponseHook(&self, hook: Option<crate::adapters::ResponsePreparedHook>) {
        self.hooks.set_finish(hook);
    }
    pub fn setOnResponseBodyFinished(
        &self,
        hook: Option<crate::adapters::ResponseBodyFinishedHook>,
    ) {
        self.hooks.set_body_finished(hook);
    }
    pub fn setOnConnectionClosed(&self, hook: Option<crate::adapters::ConnectionClosedHook>) {
        self.hooks.set_connection_closed(hook);
    }
    pub(crate) fn httpHooksSnapshot(&self) -> crate::adapters::http_hooks::HookSnapshot {
        self.hooks.snapshot()
    }
    /// Directly registered callbacks/enhancers use the same safe instance decorator
    /// as DI providers. A different concrete type is never accepted.
    fn decorateDirect<T: Clone + Send + Sync + 'static>(&self, value: T) -> T {
        let Some(decorator) = self
            .context
            .container()
            .contextOptions()
            .instanceDecorator
            .clone()
        else {
            return value;
        };
        let decorate = crate::helpers::safe_instance_decorator::makeSafeInstanceDecorator(
            move |original: crate::injector::instance_wrapper::Instance| {
                let type_id = original.as_ref().type_id();
                let decorated = decorator(original)?;
                if decorated.as_ref().type_id() != type_id {
                    return Err("instanceDecorator returned an incompatible concrete type".into());
                }
                Ok(decorated)
            },
        );
        decorate(Arc::new(value.clone()))
            .downcast::<T>()
            .map(|v| (*v).clone())
            .unwrap_or(value)
    }
    fn assertSecurityFeatureCanBeEnabled(
        &self,
        state: &RouterState,
        csrf: bool,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        let name = if csrf {
            "enableCsrfProtection"
        } else {
            "useSecurityHeaders"
        };
        if !self.adapter.supportsSecurityHook() {
            return Err(format!("HTTP adapter does not support {name}()"));
        }
        if state.securityFrozen || self.context.isInitialized() {
            return Err(format!("{name}() must be called before init()/listen()"));
        }
        if if csrf {
            state.csrfEnabled
        } else {
            state.securityHeadersEnabled
        } {
            return Err(format!("{name}() can only be called once"));
        }
        Ok(())
    }
    /// Called under routerState: insert exactly once at the first feature's registration point.
    fn getSecurityHook(&self, state: &mut RouterState)
        -> Arc<crate::security::http_security_hook::HttpSecurityHook>
    {
        if let Some(hook) = &state.securityHook {
            return hook.clone();
        }
        let hook = Arc::new(crate::security::http_security_hook::HttpSecurityHook::default());
        let shared = hook.clone();
        let adapter = self.adapter.clone();
        let config = self.getConfig();
        self.middleware
            .useMiddleware(vec![Arc::new(move |request, response, next| {
                let (hook, adapter, config) = (shared.clone(), adapter.clone(), config.clone());
                Box::pin(async move {
                    let versioning = config.getVersioningOptions();
                    if let Some(error) = hook
                        .handleWithVersioning(
                            adapter.as_ref(),
                            &request,
                            &response,
                            versioning.as_ref(),
                        )
                        .map_err(HttpError::Unknown)?
                    {
                        return Err(error);
                    }
                    next().await
                })
            })]);
        state.securityHook = Some(hook.clone());
        hook
    }
    pub fn useSecurityHeaders(
        &self,
        options: &std::collections::BTreeMap<String, crate::adapters::HttpValue>,
    ) -> Result<&Self, String> {
        let mut state = self.routerState.lock().unwrap();
        self.assertSecurityFeatureCanBeEnabled(&state, false)?;
        let resolved = crate::security::security_headers::resolveSecurityHeaders(options)
            .map_err(|e| e.to_string())?;
        if resolved
            .removeHeaders
            .iter()
            .any(|name| name.eq_ignore_ascii_case("x-powered-by"))
        {
            self.adapter.disablePoweredBy()?;
        }
        self.getSecurityHook(&mut state).setHeaders(resolved);
        state.securityHeadersEnabled = true;
        Ok(self)
    }
    pub fn enableCsrfProtection(
        &self,
        options: crate::security::cross_origin_protection::CsrfProtectionOptions,
    ) -> Result<&Self, String> {
        let mut state = self.routerState.lock().unwrap();
        self.assertSecurityFeatureCanBeEnabled(&state, true)?;
        let protection =
            crate::security::cross_origin_protection::CrossOriginProtection::new(options)?;
        self.getSecurityHook(&mut state).setCrossOriginProtection(protection);
        state.csrfEnabled = true;
        Ok(self)
    }
    /// Route list is expressed in served paths (use RouteInfoPathExtractor for logical paths).
    /// Version-specific exclusions use the same parser as route selection.
    pub fn enableCsrfProtectionForRoutes(
        &self,
        options: crate::security::cross_origin_protection::CsrfProtectionOptions,
        routes: Vec<crate::middleware::routes_mapper::RouteInfo>,
    ) -> Result<(), String> {
        let mut state = self.routerState.lock().unwrap();
        self.assertSecurityFeatureCanBeEnabled(&state, true)?;
        let protection =
            crate::security::cross_origin_protection::CrossOriginProtection::new(options)?
                .resolveExclusions(routes)?;
        self.getSecurityHook(&mut state).setCrossOriginProtection(protection);
        state.csrfEnabled = true;
        Ok(())
    }
    /// Exclusions use logical paths and are resolved at init, not registration time.
    pub fn enableCsrfProtectionForLogicalRoutes(
        &self,
        options: crate::security::cross_origin_protection::CsrfProtectionOptions,
        routes: Vec<crate::middleware::routes_mapper::RouteInfo>,
    ) -> Result<(), String> {
        let mut state = self.routerState.lock().unwrap();
        self.assertSecurityFeatureCanBeEnabled(&state, true)?;
        let protection =
            crate::security::cross_origin_protection::CrossOriginProtection::new(options)?;
        // Reject invalid exclusions before taking a middleware slot.
        protection.clone().resolveExclusions(routes.clone())?;
        self.getSecurityHook(&mut state)
            .setLogicalCrossOriginProtection(protection, routes)?;
        state.csrfEnabled = true;
        Ok(())
    }
    /// Per-application signer is passed explicitly, even if the adapter is shared.
    pub fn setCookie(
        &self,
        response: &ResponseRef,
        name: &str,
        value: &str,
        options: &crate::helpers::cookies::serialize_cookie::CookieSerializeOptions,
    ) -> Result<(), String> {
        let signer = self.getConfig().getCookieSigner();
        self.adapter
            .setCookie(response, name, value, options, signer.as_deref())
    }
    pub fn clearCookie(
        &self,
        response: &ResponseRef,
        name: &str,
        options: &crate::helpers::cookies::serialize_cookie::CookieSerializeOptions,
    ) -> Result<(), String> {
        self.adapter.clearCookie(response, name, options)
    }
    pub fn setLocal(&self, key: impl Into<String>, value: impl Into<serde_json::Value>) -> Result<&Self, String> {
        self.context.assertOpen()?;
        self.getConfig().setLocal(key, value.into());
        Ok(self)
    }
    pub fn setBaseViewsDir(&self, directory: impl Into<crate::application_config::ViewDirectories>) -> Result<&Self, String> {
        self.context.assertOpen()?;
        self.getConfig().setViewDirectories(directory.into());
        Ok(self)
    }
    pub fn registerViewEngine(&self, name: &str, renderer: crate::router::router_response_controller::ViewRenderer)
        -> Result<&Self, String>
    {
        self.context.assertOpen()?;
        self.getConfig().registerViewEngine(name, renderer)?;
        Ok(self)
    }
    /// Select a registered engine by extension or supply a renderer directly.
    pub fn setViewEngine(
        &self,
        renderer: impl Into<crate::application_config::ViewEngine>,
    ) -> Result<&Self, String> {
        self.context.assertOpen()?;
        self.getConfig().setViewEngine(renderer.into())?;
        Ok(self)
    }
    /// Store a native WebSocket adapter. As in upstream, changing it after
    /// gateway registration does not rebind gateways that are already registered.
    pub fn useWebSocketAdapter(
        &self,
        adapter: Arc<dyn crate::NativeWebSocketAdapter>,
    ) -> Result<&Self, String> {
        self.context.assertOpen()?;
        let state = self.routerState.lock().unwrap();
        let late = state.wsRegistered;
        self.getConfig().setIoAdapter(Arc::new(adapter));
        drop(state);
        if late {
            nest_common::Logger::new("NestApplication").warn(
                "useWebSocketAdapter() was called after gateway registration. Existing gateways remain bound to their original adapter.",
            );
        }
        Ok(self)
    }
    pub async fn registerWsModule(&self) -> Result<(), String> {
        let _init = self.initLock.lock().await;
        self.context.assertOpen()?;
        self.loadSocketModule().await?;
        self.register_ws_inner().await
    }
    async fn register_ws_inner(&self) -> Result<(), String> {
        let adapter = {
            let mut state = self.routerState.lock().unwrap();
            if state.wsCloseResult.is_some() {
                return Err("WebSocket transports are closed".into());
            }
            if let Some(error) = &state.wsRegistrationError {
                return Err(error.clone());
            }
            if state.wsRegistered {
                return Ok(());
            }
            let adapter = if let Some(adapter) = self.getConfig().getIoAdapter() {
                let adapter = adapter
                    .downcast::<Arc<dyn crate::NativeWebSocketAdapter>>()
                    .map_err(|_| "application IO adapter does not implement NativeWebSocketAdapter".to_owned())?;
                (*adapter).clone()
            } else if let Some(Some(adapter)) = self.modules.socket.get() {
                adapter.clone()
            } else {
                return Ok(());
            };
            // Retain even a partially registered driver so close can clean it up.
            state.wsAdapter = Some(adapter.clone());
            adapter
        };
        let result = async {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| adapter.rejectClients()))
                .map_err(|_| "WebSocket rejectClients panicked".to_owned())??;
            crate::helpers::rethrow::invoke_callback(|| {
                adapter.register(self.context.clone(), self.getConfig(), self.adapter.clone())
            })
            .await??;
            Ok::<(), String>(())
        }
        .await;
        let mut state = self.routerState.lock().unwrap();
        state.wsRegistered = result.is_ok();
        state.wsRegistrationError = result.as_ref().err().cloned();
        result
    }
    fn accept_ws_clients(&self) -> Result<(), String> {
        let adapter = {
            let state = self.routerState.lock().unwrap();
            if state.wsAccepted || !state.wsRegistered {
                return Ok(());
            }
            state.wsAdapter.clone()
        };
        if let Some(adapter) = adapter {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| adapter.acceptClients()))
                .map_err(|_| "WebSocket acceptClients panicked".to_owned())??;
            self.routerState.lock().unwrap().wsAccepted = true;
        }
        Ok(())
    }
    async fn close_ws(&self) -> Result<(), String> {
        let adapter = {
            let state = self.routerState.lock().unwrap();
            if let Some(result) = &state.wsCloseResult {
                return result.clone();
            }
            state.wsAdapter.clone()
        };
        let unused = self.modules.socket.get().and_then(Option::as_ref)
            .filter(|loaded| !adapter.as_ref().is_some_and(|active| Arc::ptr_eq(active, loaded)));
        let result = if let Some(adapter) = adapter {
            // close() stops accepting clients and releases all registered gateway
            // resources, including a partially registered adapter.
            crate::helpers::rethrow::invoke_callback(|| adapter.close())
                .await
                .and_then(|v| v)
        } else {
            Ok(())
        };
        let result = if let Some(module) = unused {
            result.and(crate::helpers::rethrow::invoke_callback(|| module.close()).await.and_then(|v| v))
        } else { result };
        let mut state = self.routerState.lock().unwrap();
        state.wsAccepted = false;
        state.wsCloseResult = Some(result.clone());
        result
    }
    /// Registration uses this application's live router and middleware state.
    /// getHttpAdapter retains the independently owned transport handle.
    pub fn httpAdapter(&self) -> crate::HttpAdapter<'_, Self> {
        crate::HttpAdapter::new(self)
    }
    pub fn getHttpAdapter(&self) -> Arc<dyn AbstractHttpAdapter> {
        self.adapter.clone()
    }
    /// Snapshot of the published HTTP routes, including discovered routes after init.
    pub fn getRoutes(&self) -> Arc<[ResolvedRoute]> {
        self.routes.getRoutes()
    }
    pub fn getApplicationContext(&self) -> &NestApplicationContext {
        &self.context
    }
    pub fn get(
        &self,
        token: &crate::injector::instance_wrapper::InjectionToken,
        options: Option<crate::injector::module_ref::ModuleRefGetOrResolveOpts>,
    ) -> Result<crate::injector::abstract_instance_resolver::InstanceResult, String> {
        self.context.get(token, options)
    }
    pub async fn resolve(
        &self,
        token: &crate::injector::instance_wrapper::InjectionToken,
        context: Option<crate::injector::ContextId>,
        options: Option<crate::injector::module_ref::ModuleRefGetOrResolveOpts>,
    ) -> Result<crate::injector::abstract_instance_resolver::InstanceResult, String> {
        self.context.resolve(token, context, options).await
    }
    pub async fn select<Kind>(
        &self,
        definition: impl crate::interfaces::module_definition_interface::IntoModuleDefinition<Kind>,
    ) -> Result<NestApplicationContext, String> {
        self.context.select(definition).await
    }
    pub async fn selectWithOptions<Kind>(
        &self,
        definition: impl crate::interfaces::module_definition_interface::IntoModuleDefinition<Kind>,
        options: nest_common::SelectOptions,
    ) -> Result<NestApplicationContext, String> {
        self.context.selectWithOptions(definition, options).await
    }
    pub fn registerRequestByContextId(
        &self,
        request: crate::injector::instance_wrapper::Instance,
        context: &crate::injector::ContextId,
    ) -> Result<(), String> {
        self.context.registerRequestByContextId(request, context)
    }
    pub fn getConfig(&self) -> Arc<ApplicationConfig> {
        self.context.container().applicationConfig()
    }
    pub(crate) fn setMountedFallback(&self, prefix: String,
        handler: Option<crate::router::router_proxy::RouterProxyCallback>) -> Result<(), String> {
        self.context.assertOpen()?;
        self.routes.setMountedFallback(prefix, handler);
        Ok(())
    }
    /// Application-specific not-found callback. An unsent result falls through to 404 filters.
    pub fn setNotFoundHandler(
        &self,
        handler: Option<crate::router::router_proxy::RouterProxyCallback>,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.routes.setNotFoundHandler(handler);
        Ok(())
    }
    /// Optional adapter-level error callback. Falls back to the filter chain if it
    /// returns without a committed response. Never re-enters itself on failure.
    pub fn setErrorHandler(
        &self,
        handler: Option<crate::router::router_proxy::RouterExceptionCallback>,
    ) -> Result<(), String> {
        self.context.assertOpen()?;
        self.routes.setErrorHandler(handler);
        Ok(())
    }
    fn bindRouteHook(&self, routes: &mut [ResolvedRoute]) {
        let hook = self.getOnRouteTriggered();
        for route in routes {
            route.routeHook = hook.clone();
        }
    }
    pub fn registerRouter(&self, mut routes: Vec<ResolvedRoute>) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bindRouteHook(&mut routes);
        let mut state = self.routerState.lock().unwrap();
        let mut combined = routes.clone();
        let hooks = state.discovered.as_ref().map(|(discovered, hooks)| {
            combined.extend(discovered.iter().cloned());
            hooks
        });
        self.routes.publishRoutes(combined, hooks.filter(|_| state.routerHooksRegistered))?;
        state.manual = routes;
        Ok(())
    }
    /// Register one native HTTP handler without replacing previously registered routes.
    pub fn registerHttpRoute(&self, mut route: ResolvedRoute) -> Result<(), String> {
        self.context.assertOpen()?;
        self.bindRouteHook(std::slice::from_mut(&mut route));
        let mut state = self.routerState.lock().unwrap();
        let mut manual = state.manual.clone();
        manual.push(route);
        let mut combined = manual.clone();
        let hooks = state.discovered.as_ref().map(|(discovered, hooks)| {
            combined.extend(discovered.iter().cloned());
            hooks
        });
        self.routes.publishRoutes(combined, hooks.filter(|_| state.routerHooksRegistered))?;
        state.manual = manual;
        Ok(())
    }
    pub fn registerMiddleware(&self, module: &str, mut config: Vec<MiddlewareConfiguration>) {
        let matching = self.adapter.getRouteMatchingOptions();
        let pathOptions = self.adapter.getSecurityRouteMatchingOptions();
        for entry in &mut config {
            entry.forRoutes = std::mem::take(&mut entry.forRoutes)
                .into_iter()
                .map(|r| {
                    r.withMatchingOptions(matching)
                        .withPathOptions(pathOptions)
                })
                .collect();
            entry.exclude = std::mem::take(&mut entry.exclude)
                .into_iter()
                .map(|r| {
                    r.withMatchingOptions(matching)
                        .withPathOptions(pathOptions)
                })
                .collect();
        }
        let _state = self.routerState.lock().unwrap();
        self.middleware.registerMiddleware(module, config)
    }
    /// Explicit route refresh after a lazy module load or prefix/versioning change.
    /// Requests keep an immutable route + middleware snapshot until completion.
    pub async fn refreshRoutes(&self) -> Result<(), String> {
        self.init().await?;
        let _init = self.initLock.lock().await;
        self.context.assertOpen()?;
        self.registerDiscoveredRouter().await
    }
    /// Use the same conflict checks, ordering and publication for bootstrap
    /// and a refresh. Keep the previous snapshot on registration failure.
    async fn registerDiscoveredRouter(&self) -> Result<(), String> {
        let _graph = self.context.container().tryGraphRead()?;
        let (mut discovered, hooks) = self
            .routes
            .resolveModuleRoutesWithHooks(self.context.container())?;
        self.bindRouteHook(&mut discovered);
        let (configurations, order) = self.middleware.loadMiddlewareConfigurationForMatching(
            self.context.container(),
            &discovered,
            self.adapter.getRouteMatchingOptions(),
            self.adapter.getSecurityRouteMatchingOptions(),
            true,
        ).await?;
        let mut state = self.routerState.lock().unwrap();
        let mut combined = state.manual.clone();
        combined.extend(discovered.clone());
        self.routes.publishRoutes(combined, state.routerHooksRegistered.then_some(&hooks))?;
        if self.context.container().contextOptions().snapshot {
            self.context
                .container()
                .serializedGraph()
                .replaceHttpEntrypoints(
                    discovered
                        .iter()
                        .filter_map(|r| r.graphEntrypoint.clone())
                        .collect(),
                    self.context.container(),
                    &configurations,
                );
        }
        self.middleware.container.publish(configurations, order);
        state.discovered = Some((discovered, hooks));
        Ok(())
    }
    fn httpReady(&self) -> bool {
        let ready = {
            let state = self.routerState.lock().unwrap();
            state.adapterInitialized
                && state.routerHooksRegistered
                && state.discovered.is_some()
                && (!state.wsRegistered || state.wsAccepted)
        };
        ready && self.context.isInitialized()
    }
    pub async fn init(&self) -> Result<(), String> {
        if self.httpReady() {
            return self.context.assertOpen();
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let app = self.clone();
            return runtime
                .spawn(async move { app.init_inner().await })
                .await
                .map_err(|e| format!("HTTP initialization task failed: {e}"))?;
        }
        self.init_inner().await
    }
    async fn init_inner(&self) -> Result<(), String> {
        let _init = self.initLock.lock().await;
        self.context.assertOpen()?;
        if self.httpReady() { return Ok(()); }
        struct Flush<'a>(&'a NestApplicationContext);
        impl Drop for Flush<'_> {
            fn drop(&mut self) {
                self.0.container().logger().flushLogsIfAutoFlushEnabled();
            }
        }
        let _flush = Flush(&self.context);
        let (socket, microservices) = tokio::join!(self.loadSocketModule(), self.loadMicroservicesModule());
        socket?;
        microservices?;
        if !self.routerState.lock().unwrap().optionsApplied {
            self.applyOptions()?;
            self.routerState.lock().unwrap().optionsApplied = true;
        }
        let adapter_initialized = {
            let mut state = self.routerState.lock().unwrap();
            if !state.securityFrozen && let Some(hook) = &state.securityHook {
                hook.init(self.getConfig())?;
            }
            state.securityFrozen = true;
            state.adapterInitialized
        };
        if !adapter_initialized {
            crate::helpers::rethrow::invoke_callback(|| self.adapter.init()).await??;
            self.routerState.lock().unwrap().adapterInitialized = true;
        }
        if self.routerState.lock().unwrap().parserBoundary.is_none() {
            self.registerParserMiddleware()?;
        }
        self.registerModules().await?;
        if self.routerState.lock().unwrap().discovered.is_none() {
            self.registerDiscoveredRouter().await?;
        }
        self.context.initWithRouterHooks(|| self.registerRouterHooks()).await?;
        self.accept_ws_clients()?;
        self.context.container().logger().log(crate::constants::Messages::APPLICATION_READY);
        Ok(())
    }
    fn registerRouterHooks(&self) -> Result<(), String> {
        let mut state = self.routerState.lock().unwrap();
        if state.routerHooksRegistered {
            return Ok(());
        }
        let (_, hooks) = state.discovered.as_ref().ok_or("HTTP routes not registered")?;
        // Use the already sorted snapshot, including any manual routes added
        // by onModuleInit. The adapter contract permits repeated publication.
        let routes = self.routes.getRoutes();
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.adapter.registerResolvedRoutesWithHooks(&routes, hooks)
        })).map_err(|_| "adapter router hook registration panicked".to_owned())??;
        state.routerHooksRegistered = true;
        Ok(())
    }
    /// The accept loop owns a dispatch-only clone, not the listener control Arc.
    pub(crate) fn forTransport(&self) -> Self {
        Self {
            platformServer: None,
            server: Arc::new(Default::default()),
            dispatchServer: Some(self.dispatchServer.clone().unwrap_or_else(|| Arc::downgrade(&self.server))),
            externalDispatch: Arc::new(Mutex::new(None)),
            ..self.clone()
        }
    }
    pub async fn listen(&self, port: impl ToString) -> Result<std::net::SocketAddr, String> {
        self.listenWithHost(port, "0.0.0.0").await
    }
    pub async fn listenWithCallback(
        &self, port: impl ToString, host: Option<&str>, callback: impl FnOnce(),
    ) -> Result<std::net::SocketAddr, String> {
        let address = self.listenWithHost(port, host.unwrap_or("0.0.0.0")).await?;
        callback();
        Ok(address)
    }
    pub async fn listenWithHost(
        &self,
        port: impl ToString,
        host: &str,
    ) -> Result<std::net::SocketAddr, String> {
        self.listenWithOptions(crate::adapters::http_adapter::parsePort(port)?, host, Default::default()).await
    }
    pub async fn listenWithOptions(
        &self,
        port: u16,
        host: &str,
        options: crate::adapters::HttpServerOptions,
    ) -> Result<std::net::SocketAddr, String> {
        self.context.assertNotInPreviewMode("listen")?;
        if self.adapter.ownsHttpServer() {
            let info = self
                .listenTargetWithOptions(
                    crate::HttpListenTarget::Tcp {
                        host: host.to_owned(),
                        port,
                    },
                    options,
                )
                .await?;
            return match info.address {
                crate::HttpBoundAddress::Tcp(addr) => Ok(addr),
                crate::HttpBoundAddress::Ipc(_) => {
                    Err("adapter returned an IPC address for a TCP listen request".into())
                }
            };
        }
        if !self.adapter.supportsNetworkTransport() {
            return Err("adapter does not support TCP transport; use NestFactory::createHttp or HyperHttpAdapter".into());
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return Err("listen requires a Tokio runtime with I/O and time enabled".into());
        }
        self.server.listen(self, host, port, options).await
    }
    /// Bind an adapter-owned TCP/TLS or IPC listener. Native Hyper TCP is also supported.
    pub async fn listenTarget(
        &self,
        target: crate::HttpListenTarget,
    ) -> Result<crate::HttpListenerInfo, String> {
        self.listenTargetWithOptions(target, Default::default())
            .await
    }
    pub async fn listenTargetWithOptions(
        &self,
        target: crate::HttpListenTarget,
        options: crate::adapters::HttpServerOptions,
    ) -> Result<crate::HttpListenerInfo, String> {
        self.context.assertNotInPreviewMode("listen")?;
        options.validate()?;
        if !self.adapter.ownsHttpServer() {
            if !self.adapter.supportsNetworkTransport() {
                return Err("this adapter does not support the requested listener target".into());
            }
            if tokio::runtime::Handle::try_current().is_err() {
                return Err("listen requires a Tokio runtime with I/O and time enabled".into());
            }
            return self.server.listenTarget(self, target, options).await;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let app = self.clone();
            return runtime
                .spawn(async move { app.listen_external_inner(target, options).await })
                .await
                .map_err(|e| format!("HTTP listener task failed: {e}"))?;
        }
        self.listen_external_inner(target, options).await
    }
    async fn listen_external_inner(
        &self,
        target: crate::HttpListenTarget,
        options: crate::adapters::HttpServerOptions,
    ) -> Result<crate::HttpListenerInfo, String> {
        self.init().await?;
        let _listen = self.externalListenLock.lock().await;
        self.context.assertOpen()?;
        if self.routerState.lock().unwrap().externalListener.is_some() {
            return Err("HTTP server already listening".into());
        }
        let requested = target.clone();
        // A platform may retain this callback; use a weak dispatcher to avoid
        // an adapter -> application -> adapter ownership cycle.
        // Keep the actual dispatch owner in Core while the listener is active.
        let owner = Arc::new(self.forTransport());
        let weak = Arc::downgrade(&owner);
        let dispatch: crate::HttpDispatch = Arc::new(move |request| {
            let owner = weak.upgrade();
            Box::pin(async move {
                let owner = owner.ok_or("HTTP application has closed")?;
                owner.dispatch(request).await
            })
        });
        let info = crate::helpers::rethrow::invoke_callback(|| {
            self.adapter.listenHttpWithHooks(
                target,
                options,
                dispatch,
                crate::adapters::HttpWireHooks::new(&self.hooks),
            )
        })
        .await??;
        if !matches!(
            (&requested, &info.address),
            (
                crate::HttpListenTarget::Tcp { .. },
                crate::HttpBoundAddress::Tcp(_)
            ) | (
                crate::HttpListenTarget::Ipc(_),
                crate::HttpBoundAddress::Ipc(_)
            )
        ) {
            let _ = crate::helpers::rethrow::invoke_callback(|| self.adapter.close()).await;
            return Err("adapter listener returned an incompatible address type".into());
        }
        let mut state = self.routerState.lock().unwrap();
        state.externalListener = Some(info.clone());
        drop(state);
        *self.externalDispatch.lock().unwrap() = Some(owner);
        self.context
            .container()
            .getHttpAdapterHostRef()
            .set_listening(true);
        Ok(info)
    }
    pub async fn getListenerInfo(&self) -> Option<crate::HttpListenerInfo> {
        if let Some(info) = self.routerState.lock().unwrap().externalListener.clone() {
            return Some(info);
        }
        self.nativeServer()?.listenerInfo().await
    }
    fn nativeServer(&self) -> Option<Arc<crate::adapters::http_server::ServerControl>> {
        match &self.dispatchServer {
            Some(weak) => weak.upgrade(),
            None => Some(self.server.clone()),
        }
    }
    pub fn getPlatformHttpServer(&self) -> Option<crate::injector::instance_wrapper::Instance> {
        self.platformServer.clone().or_else(|| self.adapter.getHttpServer()).or_else(|| {
            if self.adapter.supportsNetworkTransport() && !self.adapter.ownsHttpServer() {
                Some(self.nativeServer()? as crate::injector::instance_wrapper::Instance)
            } else {
                None
            }
        })
    }
    pub fn getHttpServer(&self) -> Option<crate::injector::instance_wrapper::Instance> {
        self.getPlatformHttpServer()
    }
    /// TCP listener address. IPC uses getListenerInfo().
    pub async fn getHttpAddress(&self) -> Option<std::net::SocketAddr> {
        match self.getListenerInfo().await?.address {
            crate::HttpBoundAddress::Tcp(addr) => Some(addr),
            crate::HttpBoundAddress::Ipc(_) => None,
        }
    }
    pub fn getUnderlyingHttpServer(&self) -> Option<crate::injector::instance_wrapper::Instance> {
        self.getPlatformHttpServer()
    }
    pub async fn getUrl(&self) -> Result<String, String> {
        let info = self
            .getListenerInfo()
            .await
            .ok_or("Call listen() before getUrl()")?;
        let protocol = if info.secure { "https" } else { "http" };
        match info.address {
            crate::HttpBoundAddress::Tcp(addr) => {
                Ok(Self::formatAddress(addr).replacen("http://", &format!("{protocol}://"), 1))
            }
            crate::HttpBoundAddress::Ipc(path) => {
                if cfg!(windows) {
                    Ok(path)
                } else {
                    let encoded = path
                        .bytes()
                        .map(|b| {
                            if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
                                (b as char).to_string()
                            } else {
                                format!("%{b:02X}")
                            }
                        })
                        .collect::<String>();
                    Ok(format!("{protocol}+unix://{encoded}"))
                }
            }
        }
    }
    fn formatAddress(mut addr: std::net::SocketAddr) -> String {
        if addr.ip().is_unspecified() {
            addr.set_ip(if addr.is_ipv4() {
                std::net::Ipv4Addr::LOCALHOST.into()
            } else {
                std::net::Ipv6Addr::LOCALHOST.into()
            });
        }
        format!("http://{addr}")
    }
    pub async fn host(&self) -> Option<String> {
        self.getHttpAddress().await.map(|addr| addr.ip().to_string())
    }
    pub fn getProtocol(&self) -> &'static str {
        let secure = if self.adapter.ownsHttpServer() {
            self.routerState.lock().unwrap().externalListener.as_ref()
                .is_some_and(|info| info.secure)
        } else {
            self.nativeServer().and_then(|server| server.secure())
                .unwrap_or_else(|| self.getConfig().tcpHandshake.get().is_some())
        };
        if secure { "https" } else { "http" }
    }
    /// Connect a separately linked native microservice driver to this DI container.
    pub fn connectMicroservice(
        &self,
        name: impl Into<String>,
        driver: Arc<dyn crate::NativeTransport>,
    ) -> Result<crate::ConnectedMicroservice, String> {
        self.connectMicroserviceWithOptions(name, driver, Default::default())
    }
    /// Equivalent to upstream hybrid application options. No additional DI container.
    pub fn connectMicroserviceWithOptions(
        &self,
        name: impl Into<String>,
        driver: Arc<dyn crate::NativeTransport>,
        options: crate::HybridApplicationOptions,
    ) -> Result<crate::ConnectedMicroservice, String> {
        self.context.assertOpen()?;
        self.transports
            .register(name.into(), driver, &self.context, options)
    }
    pub fn getMicroservices(&self) -> Vec<crate::ConnectedMicroservice> {
        self.transports.services(&self.context)
    }
    pub fn getTransportRegistrations(&self) -> Vec<crate::ConnectedTransport> {
        self.transports.entries()
    }
    pub async fn startAllMicroservices(&self) -> Result<(), String> {
        self.context.assertNotInPreviewMode("startAllMicroservices")?;
        self.context.assertOpen()?;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            // Keep ownership of all starts after the caller observes the first
            // error. closeAll can interrupt the outstanding starts via shutdown.
            let (sender, mut failure) = tokio::sync::oneshot::channel();
            let transports = self.transports.clone();
            let context = self.context.clone();
            let mut task = runtime.spawn(async move {
                transports.startAllReporting(context, Some(sender)).await
            });
            tokio::select! {
                biased;
                Ok(error) = &mut failure => return Err(error),
                result = &mut task => return result.map_err(|e| format!("Microservice startup task failed: {e}"))?,
            }
        }
        // Connected microservices do not own HTTP initialization or shared DI
        // lifecycle hooks. NestApplication::init/listen runs those hooks once.
        self.transports.startAll(self.context.clone()).await
    }
    pub async fn close(&self) -> Result<(), String> {
        self.closeWithSignal(None).await
    }
    pub async fn closeWithSignal(&self, signal: Option<String>) -> Result<(), String> {
        let app = self.clone();
        self.closeFlight.run(async move { app.close_inner(signal).await }).await
    }
    async fn close_inner(&self, signal: Option<String>) -> Result<(), String> {
        let _external = self.externalListenLock.lock().await;
        // Wait for a partial or successful init before invoking driver hooks.
        let _init = self.initLock.lock().await;
        let before = self.prepareAdapterClose().await;
        let lifecycle = self
            .context
            .closeWithDisposer(signal, || self.disposeAdapter())
            .await;
        // Context can already have been closed via a selected view. Still dispose the adapter.
        let disposal = self.disposeAdapter().await;
        before.and(lifecycle).and(disposal)
    }
    async fn prepareAdapterClose(&self) -> Result<(), String> {
        if let Some(result) = self.routerState.lock().unwrap().adapterBeforeClosed.clone() {
            return result;
        }
        let result = crate::helpers::rethrow::invoke_callback(|| self.adapter.beforeClose())
            .await
            .and_then(|v| v);
        self.routerState.lock().unwrap().adapterBeforeClosed = Some(result.clone());
        result
    }
    async fn disposeAdapter(&self) -> Result<(), String> {
        if let Some(result) = self.routerState.lock().unwrap().adapterClosed.clone() {
            return result;
        }
        // Gateways can own pending HTTP long polls. Close them before
        // joining the listener. Continue teardown even when a driver fails.
        let socket = self.close_ws().await;
        let module_result = if let Some(Some(module)) = self.modules.microservices.get() {
            crate::helpers::rethrow::invoke_callback(|| module.close()).await.and_then(|v| v)
        } else { Ok(()) };
        let server = self.server.stop().await;
        let adapter = crate::helpers::rethrow::invoke_callback(|| self.adapter.close())
            .await.and_then(|v| v);
        self.context.container().getHttpAdapterHostRef().set_listening(false);
        self.routerState.lock().unwrap().externalListener = None;
        self.externalDispatch.lock().unwrap().take();
        let connected = self.transports.closeAll().await;
        let result = socket.and(module_result).and(server).and(adapter).and(connected);
        self.routerState.lock().unwrap().adapterClosed = Some(result.clone());
        result
    }
    /// Explicit native signal waiter. No detached signal task retains the app.
    pub async fn waitForShutdownSignal(&self) -> Result<(), String> {
        let name = NestApplicationContext::listenToShutdownSignals().await?;
        self.closeWithSignal(Some(name)).await
    }
    /// Start automatic signal handling. Keep or await the returned future only
    /// if the caller needs the shutdown outcome. Manual close disarms the wait.
    pub fn enableShutdownHooks(
        &self,
        signals: &[crate::hooks::shutdown_signals::ShutdownSignal],
    ) -> Result<impl std::future::Future<Output = Result<(), String>> + Send + use<>, String> {
        let app = self.clone();
        self.context
            .registerShutdownHooks(signals, move |signal| async move {
                let result = app.closeWithSignal(Some(signal.clone())).await;
            crate::hooks::shutdown_signals::terminate_after_shutdown(&signal, result)
            })
    }
    pub fn useLogger(&self, logger: Option<crate::errors::exception_handler::LogSink>) {
        self.context.useLogger(logger);
    }
    pub fn useLoggerService(&self, logger: std::sync::Arc<dyn nest_common::LoggerService>) {
        self.context.useLoggerService(logger);
    }
    pub fn useLogLevels(&self, levels: Vec<nest_common::LogLevel>) {
        self.context.useLogLevels(levels);
    }
    pub fn useLocalLogger(&self, logger: Option<crate::errors::exception_handler::LogSink>) {
        self.context.useLocalLogger(logger);
    }
    pub fn flushLogs(&self) {
        self.context.flushLogs();
    }
    pub fn flushLogsOnOverride(&self) {
        self.context.flushLogsOnOverride();
    }
    pub fn setGlobalPrefix(&self, prefix: &str) -> &Self {
        self.getConfig().setGlobalPrefix(prefix);
        self
    }
    pub fn setGlobalPrefixWithOptions(
        &self,
        prefix: &str,
        options: crate::application_config::GlobalPrefixOptions,
    ) -> &Self {
        self.getConfig().set_global_prefix_config(prefix, options);
        self
    }
    pub fn enableVersioning(&self, options: impl crate::application_config::IntoVersioningOptions) -> &Self {
        self.getConfig().enableVersioning(options);
        self
    }
    /// `None` entries represent VERSION_NEUTRAL. The legacy API is unchanged.
    pub fn enableVersioningWithDefault(
        &self,
        options: crate::application_config::VersioningOptions,
        defaults: Vec<Option<String>>,
    ) {
        self.getConfig()
            .enableVersioningWithDefault(options, defaults);
    }
    fn inspectDirectEnhancers(&self, subtype: &str, count: usize) {
        let container = self.context.container();
        if !container.contextOptions().snapshot {
            return;
        }
        let graph = container.serializedGraph();
        let mut state = self.routerState.lock().unwrap();
        for _ in 0..count {
            let id = state.directEnhancerSequence;
            state.directEnhancerSequence += 1;
            graph.insertOrphanedEnhancer(
                crate::inspector::interfaces::extras_interface::OrphanedEnhancerDefinition {
                    subtype: subtype.into(),
                    r#ref: format!("native-direct-{subtype}-{id}"),
                },
            );
        }
    }
    pub fn useGlobalGuards(&self, guards: Vec<crate::guards::guards_consumer::Guard>) -> &Self {
        let count = guards.len();
        self.getConfig()
            .useGlobalGuards(
                guards
                    .into_iter()
                    .map(|g| {
                        Arc::new(self.decorateDirect(g))
                            as crate::injector::instance_wrapper::Instance
                    })
                    .collect(),
            )
            .expect("typed enhancer registration");
        self.inspectDirectEnhancers("guard", count);
        self
    }
    pub fn useGlobalPipes(&self, pipes: Vec<crate::pipes::pipes_consumer::PipeTransform>) -> &Self {
        let count = pipes.len();
        self.getConfig()
            .useGlobalPipes(
                pipes
                    .into_iter()
                    .map(|g| {
                        Arc::new(self.decorateDirect(g))
                            as crate::injector::instance_wrapper::Instance
                    })
                    .collect(),
            )
            .expect("typed enhancer registration");
        self.inspectDirectEnhancers("pipe", count);
        self
    }
    pub fn useGlobalInterceptors(
        &self,
        interceptors: Vec<crate::interceptors::interceptors_consumer::NestInterceptor>,
    ) -> &Self {
        let count = interceptors.len();
        self.getConfig()
            .useGlobalInterceptors(
                interceptors
                    .into_iter()
                    .map(|g| {
                        Arc::new(self.decorateDirect(g))
                            as crate::injector::instance_wrapper::Instance
                    })
                    .collect(),
            )
            .expect("typed enhancer registration");
        self.inspectDirectEnhancers("interceptor", count);
        self
    }
    pub fn useGlobalFilters(
        &self,
        filters: Vec<
            crate::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata,
        >,
    ) -> &Self {
        let count = filters.len();
        let values: Vec<crate::injector::instance_wrapper::Instance> = filters
            .into_iter()
            .map(|g| {
                Arc::new(self.decorateDirect(g)) as crate::injector::instance_wrapper::Instance
            })
            .collect();
        let config = self.getConfig();
        config
            .useGlobalFilters(values)
            .expect("typed enhancer registration");
        self.inspectDirectEnhancers("filter", count);
        self
    }
    pub fn useGlobalSelectedFilters(
        &self,
        filters: Vec<
            crate::router::interfaces::exceptions_filter_interface::SelectedExceptionFilter,
        >,
    ) {
        let count = filters.len();
        self.getConfig()
            .useGlobalFilters(
                filters
                    .into_iter()
                    .map(|filter| {
                        Arc::new(self.decorateDirect(filter))
                            as crate::injector::instance_wrapper::Instance
                    })
                    .collect(),
            )
            .expect("typed enhancer registration");
        self.inspectDirectEnhancers("filter", count);
    }
    /// Executes an already parsed request in-process. A network adapter will call this entry.
    pub async fn dispatch(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.dispatchInner(request, None).await
    }
    /// Routes a platform body-parser failure through the registered middleware/error pipeline.
    pub async fn dispatchBodyError(
        &self,
        request: HttpRequest,
        error: HttpError,
    ) -> Result<HttpResponse, String> {
        self.dispatchInner(request, Some(error)).await
    }
    async fn dispatchInner(
        &self,
        request: HttpRequest,
        bodyError: Option<HttpError>,
    ) -> Result<HttpResponse, String> {
        let lifetime = request.lifetime();
        let response = self.dispatchRequest(request, bodyError).await?;
        self.adapter.retainRequestLifetime(&response, lifetime);
        Ok(response)
    }
    async fn dispatchRequest(
        &self,
        mut request: HttpRequest,
        bodyError: Option<HttpError>,
    ) -> Result<HttpResponse, String> {
        self.context.assertNotInPreviewMode("dispatch")?;
        self.init().await?;
        // HttpRequest::new is the convenience canonicalizing constructor.
        // A platform-supplied wire method must retain its exact case.
        request.normalizeHeaders();
        let head = request.method == "HEAD";
        let response = RouterExecutionContext::emptyResponse();
        let hooks = self.hooks.snapshot();
        if let Err(error) = self.adapter.prepareRequest(&mut request) {
            return self.finishDispatchError(HttpError::new(400, error), Arc::new(request),
                &response, head, &hooks).await;
        }
        let versioning = self.getConfig().getVersioningOptions();
        if let Err(error) =
            crate::middleware::utils::prepareRequestedVersions(&mut request, versioning.as_ref())
        {
            return self
                .finishDispatchError(
                    HttpError::Unknown(error),
                    Arc::new(request),
                    &response,
                    head,
                    &hooks,
                )
                .await;
        }
        if let Some(error) = bodyError {
            let (boundary, snapshot) = {
                let state = self.routerState.lock().unwrap();
                (
                    request.extensions.get::<crate::adapters::body_parser::ParserBoundary>()
                        .map_or_else(|| state.parserBoundary.unwrap_or(0), |mount| mount.0),
                    self.middleware.snapshot(),
                )
            };
            let request = Arc::new(request);
            // Same registration order as valid requests, but stop at the parser.
            // For example an earlier CORS preflight can end the response, while
            // a security hook registered before it will still apply its headers.
            let result = self
                .middleware
                .executeBeforeParser(snapshot, boundary, request.clone(), response.clone(), error)
                .await;
            return match result {
                Ok(()) if self.adapter.isHeadersSent(&response) => {
                    self.finishResponse(&request, &response, head, None, &hooks)
                }
                Ok(()) => {
                    self.finishDispatchError(
                        HttpError::Unknown(
                            "middleware completed without response or continuation".into(),
                        ),
                        request,
                        &response,
                        head,
                        &hooks,
                    )
                    .await
                }
                Err(error) => {
                    self.finishDispatchError(error, request, &response, head, &hooks)
                        .await
                }
            };
        }
        if let Some(hook) = &hooks.request {
            let result =
                crate::helpers::rethrow::invoke_callback(|| hook(&request, response.clone()))
                    .await
                    .map_err(HttpError::Unknown)
                    .and_then(|v| v);
            if let Err(error) = result {
                return self
                    .finishDispatchError(error, Arc::new(request), &response, head, &hooks)
                    .await;
            }
            if self.adapter.isHeadersSent(&response) {
                return self.finishResponse(&request, &response, head, None, &hooks);
            }
        }
        let (route_table, middleware_snapshot) = {
            let _state = self.routerState.lock().unwrap();
            let routes = self.routes.getRoutes();
            let mut snapshot = self.middleware.snapshot();
            snapshot.served = Some(routes.clone());
            (routes, snapshot)
        };
        let selection =
            self.routes
                .resolveRouteFrom(&mut request, versioning.as_ref(), &route_table, 0);
        let request = Arc::new(request);
        // Route lookup is performed early for parameter-aware middleware,
        // but a lookup failure belongs at the router boundary. An earlier
        // application middleware (including security) may still respond.
        let (route, cursor, route_error) = match selection {
            Ok((route, cursor)) => (route, cursor, None),
            Err(error) => (None, 0, Some(error)),
        };
        let context = self.createRequestContext(&request)?;
        let error_context = context.clone();
        // Track the last request used by the router for the response hook.
        // Controller errors are caught at the route boundary, not by guessing
        // their origin after middleware has returned.
        let active = Arc::new(Mutex::new(request.clone()));
        let target: MiddlewareNext = {
            let req = request.clone();
            let res = response.clone();
            let route = route.clone();
            let routes = self.routes.clone();
            let active = active.clone();
            let versioning = versioning.clone();
            Arc::new(move || {
                let route_error = route_error.clone();
                let mut req = req.withMiddlewareBody();
                let res = res.clone();
                let mut route = route.clone();
                let routes = routes.clone();
                let context = context.clone();
                let active = active.clone();
                let route_table = route_table.clone();
                let versioning = versioning.clone();
                let mut cursor = cursor;
                Box::pin(async move {
                    if let Some(error) = route_error {
                        return Err(error);
                    }
                    loop {
                        // A Next callback never creates a second DI request scope.
                        let previous = std::mem::replace(&mut *active.lock().unwrap(), req.clone());
                        drop(previous);
                        let Some(selected) = route else {
                            return routes.invokeNotFound(req, res).await;
                        };
                        if let Some(hook) = &selected.routeHook {
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                hook(&selected.method, selected.rawPath.as_deref().unwrap_or(&selected.path))
                            }))
                            .map_err(|_| {
                                HttpError::Unknown("route trigger hook panicked".into())
                            })?;
                        }
                        let execution = crate::helpers::rethrow::invoke_callback(|| {
                            routes.executeWithContinuation(
                                selected.clone(),
                                req.clone(),
                                res.clone(),
                                context.clone(),
                            )
                        })
                        .await
                        .map_err(HttpError::Unknown)
                        .and_then(|result| result);
                        match execution {
                            Ok(false) => return Ok(()),
                            Ok(true) => {}
                            Err(error) => {
                                return routes
                                    .registerExceptionHandlerInContext(
                                        error,
                                        req,
                                        res,
                                        Some(&selected),
                                        Some(&context),
                                    )
                                    .await
                                    .map_err(HttpError::Unknown);
                            }
                        }
                        let mut continued = (*req).clone();
                        let (next, offset) = routes.resolveRouteFrom(
                            &mut continued,
                            versioning.as_ref(),
                            &route_table,
                            cursor,
                        )?;
                        cursor = offset;
                        route = next;
                        req = Arc::new(continued);
                    }
                })
            })
        };
        let middleware_result = self
            .middleware
            .executeSnapshot(
                middleware_snapshot,
                request.clone(),
                response.clone(),
                target,
                Some(&error_context),
                versioning.as_ref(),
            )
            .await;
        let middleware_result = middleware_result.and_then(|()| {
            if self.adapter.isHeadersSent(&response) {
                Ok(())
            } else {
                Err(HttpError::Unknown(
                    "middleware completed without response or continuation".into(),
                ))
            }
        });
        if let Err(error) = middleware_result {
            let active_request = active.lock().unwrap().clone();
            self.routes
                .registerExceptionHandlerInContext(
                    error,
                    active_request,
                    response.clone(),
                    None,
                    Some(&error_context),
                )
                .await?;
        }
        let active_request = active.lock().unwrap().clone();
        self.finishResponse(
            &active_request,
            &response,
            head,
            Some(&error_context),
            &hooks,
        )
    }
    fn createRequestContext(&self, request: &Arc<HttpRequest>) -> Result<crate::ContextId, String> {
        let context = ContextIdFactory::getByRequestDefault(Some(&RequestContext {
            value: request.clone(),
            context_id: None,
            nested_context_ids: HashMap::new(),
        }));
        self.context
            .registerRequestByContextId(request.clone(), &context)?;
        Ok(context)
    }
    async fn finishDispatchError(
        &self,
        error: HttpError,
        request: Arc<HttpRequest>,
        response: &ResponseRef,
        head: bool,
        hooks: &crate::adapters::http_hooks::HookSnapshot,
    ) -> Result<HttpResponse, String> {
        let context = self.createRequestContext(&request)?;
        self.routes
            .registerExceptionHandlerInContext(
                error,
                request.clone(),
                response.clone(),
                None,
                Some(&context),
            )
            .await?;
        self.finishResponse(&request, response, head, Some(&context), hooks)
    }
    fn finishResponse(
        &self,
        request: &HttpRequest,
        response: &ResponseRef,
        head: bool,
        context: Option<&crate::ContextId>,
        hooks: &crate::adapters::http_hooks::HookSnapshot,
    ) -> Result<HttpResponse, String> {
        let result = snapshot(response, head)?;
        if !result.sent {
            return Err("request completed without a response".into());
        }
        if let Some(context) = context {
            self.adapter.retainRequestContext(&result, context);
        }
        if let Some(hook) = &hooks.response
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(request, &result)))
                .is_err()
        {
            self.context
                .container()
                .logger()
                .log("Response prepared hook panicked");
        }
        if let Some(hook) = &hooks.finish {
            if let Some(slot) = request.extensions
                .get::<std::sync::Weak<crate::adapters::http_server::WireFinish>>()
                .and_then(|slot| slot.upgrade()) {
                let snapshot = request.clone();
                let mut result = result.clone();
                result.ended = true;
                let hook = hook.clone();
                *slot.0.lock().unwrap() = Some(Box::new(move || hook(&snapshot, &result)));
            } else if result.ended {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(request, &result)));
            }
        }
        Ok(result)
    }
}
fn snapshot(response: &ResponseRef, head: bool) -> Result<HttpResponse, String> {
    let mut result = response.lock().unwrap().clone();
    if head {
        let status = result.status.unwrap_or(200);
        if !(100..200).contains(&status)
            && !matches!(status, 204 | 205 | 304)
            && let Some(body) = result.body.as_ref()
        {
            use crate::adapters::HttpValue as V;
            let description = if let Some(value) = body.downcast_ref::<V>() {
                match value {
                    V::Null => Some((0, None)),
                    V::String(text) => Some((text.len(), Some("text/html; charset=utf-8"))),
                    V::Bytes(bytes) => Some((bytes.len(), Some("application/octet-stream"))),
                    value => Some((
                        serde_json::to_vec(&crate::helpers::json_value::to_json(value)?)
                            .map_err(|e| e.to_string())?
                            .len(),
                        Some("application/json; charset=utf-8"),
                    )),
                }
            } else if let Some(value) = body.downcast_ref::<serde_json::Value>() {
                Some((
                    serde_json::to_vec(value).map_err(|e| e.to_string())?.len(),
                    Some("application/json; charset=utf-8"),
                ))
            } else {
                None
            };
            if let Some((length, mime)) = description {
                if !result
                    .headers
                    .keys()
                    .any(|k| k.eq_ignore_ascii_case("content-length"))
                {
                    result
                        .headers
                        .insert("content-length".into(), vec![length.to_string()]);
                }
                if let Some(mime) = mime
                    && !result
                        .headers
                        .keys()
                        .any(|k| k.eq_ignore_ascii_case("content-type"))
                {
                    result
                        .headers
                        .insert("content-type".into(), vec![mime.into()]);
                }
            }
        }
        result.body = None;
    }
    Ok(result)
}
