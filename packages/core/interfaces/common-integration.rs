use crate::{
    Reflector,
    injector::{
        instance_wrapper::{DependencySpec, Instance, NativeConstructor, Provider, Scope},
        module::ProviderRegistration,
    },
    interfaces::module_definition_interface::{
        ForwardReference, ModuleDefinition, ModuleMetadata, NativeInjectable, NativeProvider,
    },
};
use nest_common::{
    MetadataReader, Provider as CommonProvider,
    interfaces::modules::{ConfigurableModuleMetadata, ProviderKind},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

impl From<CommonProvider> for NativeProvider {
    fn from(provider: CommonProvider) -> Self {
        let (kind, constructor) = match provider.kind {
            ProviderKind::Value(value) => (Provider::Value(value), None),
            ProviderKind::Existing(token) => (Provider::Existing(token), None),
            ProviderKind::Factory { inject, factory } => {
                let tokens = inject.iter().map(|dep| dep.token.clone()).collect();
                let dependencies = inject
                    .into_iter()
                    .map(|dep| {
                        if dep.optional {
                            DependencySpec::optional(dep.token)
                        } else {
                            DependencySpec::required(dep.token)
                        }
                    })
                    .collect();
                (
                    Provider::Factory { inject: tokens },
                    Some(NativeConstructor {
                        dependencies,
                        properties: Vec::new(),
                        factory,
                    }),
                )
            }
        };
        let mut registration = ProviderRegistration::custom(provider.token, provider.name, kind);
        registration.scope = provider.scope;
        registration.durable = provider.durable;
        let mut native = NativeProvider::new(registration);
        native.constructor = constructor;
        native
    }
}

impl ConfigurableModuleMetadata for ModuleMetadata {
    type Definition = ModuleDefinition;
    fn addImports(&mut self, imports: Vec<ModuleDefinition>) {
        self.imports.extend(imports);
    }
    fn addProviders(&mut self, providers: Vec<CommonProvider>) {
        self.providers
            .extend(providers.into_iter().map(NativeProvider::from));
    }
    fn setDynamicFingerprint(&mut self, id: &str) {
        self.dynamicFingerprint
            .get_or_insert_with(String::new)
            .push_str(id);
    }
    fn intoDynamic(self) -> ModuleDefinition {
        ModuleDefinition::dynamic_module(self)
    }
}

struct ConvertedModule {
    _source: Weak<nest_common::ModuleMetadata>,
    target: Weak<ModuleMetadata>,
}
type ModuleConversions = Arc<Mutex<HashMap<(usize, bool), ConvertedModule>>>;

impl From<nest_common::DynamicModule> for ModuleDefinition {
    fn from(definition: nest_common::DynamicModule) -> Self {
        convertModule(definition, &ModuleConversions::default())
    }
}

fn convertModule(
    definition: nest_common::DynamicModule,
    cache: &ModuleConversions,
) -> ModuleDefinition {
    use nest_common::DynamicModule;
    let (source, dynamic) = match definition {
        DynamicModule::Static(source) => (source, false),
        DynamicModule::Dynamic(source) => (source, true),
        DynamicModule::Forward(reference) => {
            let cache = cache.clone();
            return ModuleDefinition::Forward(ForwardReference::new(move || {
                reference
                    .resolve()
                    .map(|definition| convertModule(definition, &cache))
            }));
        }
    };
    let key = (Arc::as_ptr(&source) as usize, dynamic);
    let definition = if dynamic {
        ModuleDefinition::Dynamic
    } else {
        ModuleDefinition::Static
    };
    if let Some(native) = cache
        .lock()
        .unwrap()
        .get(&key)
        .and_then(|cached| cached.target.upgrade())
    {
        return definition(native);
    }

    let mut native = ModuleMetadata::fromProvider(source.module.clone().into());
    native.imports = source
        .imports
        .iter()
        .cloned()
        .map(|import| convertModule(import, cache))
        .collect();
    native.providers = source
        .providers
        .iter()
        .cloned()
        .map(NativeProvider::from)
        .collect();
    native.controllers = source
        .controllers
        .iter()
        .cloned()
        .map(NativeProvider::from)
        .collect();
    native.exports = source.exports.clone();
    native.modulePath = source.modulePath.clone();
    native.global = source.global;
    native.dynamicFingerprint = source.dynamicFingerprint.clone();

    // Keep a single live definition when the same source is imported twice.
    // Weak targets let deferred references hold the cache without retaining modules.
    let mut converted = cache.lock().unwrap();
    if let Some(existing) = converted
        .get(&key)
        .and_then(|cached| cached.target.upgrade())
    {
        return definition(existing);
    }
    let target = Arc::new(native);
    converted.insert(
        key,
        ConvertedModule {
            _source: Arc::downgrade(&source),
            target: Arc::downgrade(&target),
        },
    );
    definition(target)
}

fn builtinProvider<T: Send + Sync + 'static>(
    dependencies: Vec<DependencySpec>,
    create: impl Fn(Vec<Option<Instance>>) -> Result<T, String> + Send + Sync + 'static,
) -> NativeProvider {
    NativeProvider::new(ProviderRegistration::class::<T>(
        std::any::type_name::<T>(),
        Scope::DEFAULT,
        None,
    ))
    .with_constructor(NativeConstructor::sync(dependencies, move |args| {
        Ok(Arc::new(create(args)?) as Instance)
    }))
}

macro_rules! native_pipe_provider {
    ($($pipe:ty),* $(,)?) => {$(
        impl NativeInjectable for $pipe {
            fn provider() -> NativeProvider {
                builtinProvider(Vec::new(), |_| Ok(Self::default()))
            }
        }
    )*};
}

native_pipe_provider!(
    nest_common::DefaultValuePipe,
    nest_common::ParseArrayPipe,
    nest_common::ParseBoolPipe,
    nest_common::ParseDatePipe,
    nest_common::ParseEnumPipe,
    nest_common::ParseFilePipe,
    nest_common::ParseFloatPipe,
    nest_common::ParseIntPipe,
    nest_common::ParseUUIDPipe,
    nest_common::StandardSchemaValidationPipe,
    nest_common::ValidationPipe,
);

fn serializerProvider<T: Send + Sync + 'static>(
    create: fn(Arc<dyn MetadataReader>) -> T,
) -> NativeProvider {
    use crate::injector::instance_wrapper::InjectionToken;
    builtinProvider(
        vec![DependencySpec::required(InjectionToken::of::<Reflector>())],
        move |args| {
            let reflector = args
                .into_iter()
                .next()
                .flatten()
                .ok_or("serializer requires Reflector")?
                .downcast::<Reflector>()
                .map_err(|_| "invalid serializer Reflector")?;
            Ok(create(reflector))
        },
    )
}
impl NativeInjectable for nest_common::ClassSerializerInterceptor {
    fn provider() -> NativeProvider {
        serializerProvider(Self::new)
    }
}
impl NativeInjectable for nest_common::StandardSchemaSerializerInterceptor {
    fn provider() -> NativeProvider {
        serializerProvider(Self::new)
    }
}

use crate::{
    AbstractHttpAdapter, ApplicationConfig, NestApplication, NestApplicationContext,
    adapters::StreamFuture,
    injector::{
        abstract_instance_resolver::InstanceResult, instance_wrapper::InjectionToken,
        module_ref::ModuleRef,
    },
    interfaces::native_transport_interface::{
        NativeMicroservice, NativeTransport, NativeWebSocketAdapter,
    },
    middleware::{
        MiddlewareBuilder,
        builder::{ConfigProxy, MiddlewareEntry, NestModule},
    },
};
use nest_common::{
    GetOrResolveOptions, INestApplication, INestApplicationContext, INestMicroservice,
    ITransportServer, MiddlewareConsumer, WebSocketLifecycle,
    interfaces::{ApplicationFuture, MiddlewareConfigProxy},
    contracts::route_info::IntoRoutes,
};
use std::net::SocketAddr;

use nest_common::{HttpRequest, ResponseRef, interfaces::http as server};
impl server::HttpResponseWriter for NestApplication {
    fn reply(&self, response: &ResponseRef, body: Option<Instance>, status: Option<u16>) -> Result<(), String> {
        self.getHttpAdapter().reply(response, body, status)
    }
    fn end(&self, response: &ResponseRef) -> Result<(), String> {
        self.getHttpAdapter().end(response)
    }
    fn isHeadersSent(&self, response: &ResponseRef) -> bool {
        self.getHttpAdapter().isHeadersSent(response)
    }
}
impl server::HttpServer for NestApplication {
    type StaticAssetsOptions = crate::adapters::StaticAssetsOptions;
    type ServerInstance = dyn AbstractHttpAdapter;
    fn getInstance(&self) -> Arc<Self::ServerInstance> { self.getHttpAdapter() }
    fn registerRoute(&self, method: &str, path: &str, handler: server::HttpHandler) -> Result<(), String> {
        use crate::router::{interfaces::resolved_route_interface::ResolvedRoute, router_execution_context::HandlerMetadata};
        let metadata = HandlerMetadata::new(format!("{method} {path}"),
            Arc::new(move |request, response, _, _| handler(request, response)));
        self.registerHttpRoute(ResolvedRoute::new(method, path, metadata)?)
    }
    fn r#use(&self, middleware: nest_common::contracts::middleware::Middleware) -> Result<(), String> {
        self.useMiddleware(vec![middleware])
    }
    fn createMiddlewareFactory(&self, method: &str)
        -> Box<dyn Fn(&str, nest_common::contracts::middleware::Middleware) -> Result<(), String> + '_>
    {
        let method = method.to_owned();
        Box::new(move |path, handler| {
            let path = crate::router::legacy_route_converter::LegacyRouteConverter::tryConvert(
                path.strip_suffix('$').unwrap_or(path), false);
            let route = crate::middleware::utils::CompiledRoute::new(
                crate::middleware::RouteInfo::new(path, Some(&method)),
            )?.withMatchingOptions(self.getHttpAdapter().getRouteMatchingOptions())
              .withPathOptions(self.getHttpAdapter().getSecurityRouteMatchingOptions());
            self.useMiddleware(vec![Arc::new(move |request, response, next| {
                match route.matchesMount(&request) {
                    Ok(true) => handler(request, response, next),
                    Ok(false) => next(),
                    Err(error) => Box::pin(async move { Err(nest_common::HttpError::new(400, error)) }),
                }
            })])
        })
    }
    fn applyVersionFilter(&self, handler: nest_common::contracts::middleware::Middleware,
        versions: Vec<Option<String>>, options: nest_common::VersioningOptions)
        -> nest_common::contracts::middleware::Middleware
    {
        let versions = Some(versions);
        Arc::new(move |request, response, next| {
            let matched = if matches!(options.strategy, nest_common::VersioningType::CustomExtractor(_))
                && versions.as_deref() != Some(&[None][..]) {
                let Some(extracted) = crate::middleware::utils::getRequestedVersions(&request, &options) else {
                    return Box::pin(async { Err(nest_common::HttpError::new(500, "version extractor failed")) });
                };
                versions.iter().flatten().flatten().any(|v| extracted.contains(v))
            } else {
                crate::middleware::utils::matchesRequestedVersion(&request, Some(&options), &versions, false)
            };
            if matched {
                handler(request, response, next)
            } else {
                next()
            }
        })
    }
    fn useBodyParser(&self, options: nest_common::contracts::http::HttpBodyParserOptions) -> Result<(), String> {
        self.useBodyParser(options)
    }
    fn listen<'a>(&'a self, port: u16, host: Option<&'a str>) -> ApplicationFuture<'a, SocketAddr> {
        Box::pin(async move {
            match host {
                Some(host) => self.listenWithHost(port, host).await,
                None => self.listen(port).await,
            }
        })
    }
    fn status(&self, response: &ResponseRef, status: u16) -> Result<(), String> {
        self.getHttpAdapter().status(response, status)
    }
    fn redirect(&self, response: &ResponseRef, status: u16, url: &str) -> Result<(), String> {
        self.getHttpAdapter().redirect(response, status, url)
    }
    fn setHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String> {
        self.getHttpAdapter().setHeader(response, name, value)
    }
    fn setCookie(&self, response: &ResponseRef, name: &str, value: &str, options: &nest_common::CookieSerializeOptions) -> Result<(), String> {
        self.setCookie(response, name, value, options)
    }
    fn clearCookie(&self, response: &ResponseRef, name: &str, options: &nest_common::CookieSerializeOptions) -> Result<(), String> {
        self.clearCookie(response, name, options)
    }
    fn setErrorHandler(&self, handler: Option<server::HttpErrorHandler>) -> Result<(), String> {
        self.setErrorHandler(handler)
    }
    fn setNotFoundHandler(&self, handler: Option<server::HttpFallback>) -> Result<(), String> {
        self.setNotFoundHandler(handler)
    }
    fn setBaseViewsDir(&self, directory: std::path::PathBuf) -> Result<(), String> {
        NestApplication::setBaseViewsDir(self, directory).map(|_| ())
    }
    fn setViewEngine(&self, engine: server::HttpViewRenderer) -> Result<(), String> {
        self.setViewEngine(engine).map(|_| ())
    }
    fn render<'a>(&'a self, response: &'a ResponseRef, view: &'a str, model: Instance) -> ApplicationFuture<'a, ()> {
        Box::pin(async move {
            let renderer = self.getConfig().getViewRenderer().ok_or("no view engine configured")?;
            let status = response.lock().map_err(|_| "response lock poisoned")?.status.unwrap_or(200);
            crate::router::router_response_controller::RouterResponseController::new(self.getHttpAdapter())
                .render(renderer, view, model, response, status).await
        })
    }
    fn useStaticAssets(&self, root: &std::path::Path, options: Self::StaticAssetsOptions) -> Result<(), String> {
        self.useStaticAssets(root, options).map(|_| ())
    }
    fn getRequestMethod(&self, request: &HttpRequest) -> String { self.getHttpAdapter().getRequestMethod(request) }
    fn getRequestUrl(&self, request: &HttpRequest) -> String { self.getHttpAdapter().getRequestUrl(request) }
    fn getRequestHostname(&self, request: &HttpRequest) -> Option<String> { self.getHttpAdapter().getRequestHostname(request) }
    fn enableCors(&self, options: nest_common::CorsOptions) -> Result<(), String> { self.enableCors(options) }
    fn setOnRequestHook(&self, hook: Option<crate::adapters::RequestHook>) {
        NestApplication::setOnRequestHook(self, hook);
    }
    fn registerSecurityHook(&self, hook: server::SecurityRequestHook) -> Result<(), String> {
        self.useMiddleware(vec![Arc::new(move |request, response, next| {
            let hook = hook.clone();
            Box::pin(async move {
                hook(&request, response).await?;
                next().await
            })
        })])
    }
    fn getHttpServer(&self) -> Option<Instance> { self.getPlatformHttpServer() }
    fn initHttpServer(&self, options: &nest_common::NestApplicationOptions) {
        self.getHttpAdapter().initHttpServer(options)
    }
    fn init(&self) -> ApplicationFuture<'_, ()> { Box::pin(self.init()) }
    fn beforeClose(&self) -> ApplicationFuture<'_, ()> { self.getHttpAdapter().beforeClose() }
    fn close(&self) -> ApplicationFuture<'_, ()> { Box::pin(self.close()) }
    fn getType(&self) -> &'static str { self.getHttpAdapter().getType() }
    fn isRouteOrderSensitive(&self) -> bool { self.getHttpAdapter().isRouteOrderSensitive() }
    fn getRouteMatchingOptions(&self) -> server::HttpRouteMatchingOptions { self.getHttpAdapter().getRouteMatchingOptions() }
    fn getSecurityRouteMatchingOptions(&self) -> server::HttpSecurityRouteMatchingOptions {
        self.getHttpAdapter().getSecurityRouteMatchingOptions()
    }
}

impl INestApplicationContext for NestApplicationContext {
    type InstanceResult = InstanceResult;
    type ContextId = crate::ContextId;
    type ModuleDefinition = ModuleDefinition;
    fn select<'a>(&'a self, definition: &'a ModuleDefinition) -> ApplicationFuture<'a, Self> {
        Box::pin(self.select(definition))
    }
    fn selectWithOptions<'a>(&'a self, definition:&'a ModuleDefinition, options:nest_common::SelectOptions) -> ApplicationFuture<'a,Self> {
        Box::pin(self.selectWithOptions(definition, options))
    }
    fn resolve<'a>(
        &'a self, token: &'a InjectionToken, context: Option<crate::ContextId>,
        options: Option<GetOrResolveOptions>,
    ) -> ApplicationFuture<'a, InstanceResult> {
        Box::pin(self.resolve(token, context, options))
    }
    fn registerRequestByContextId(&self, request: nest_common::Instance, context: &crate::ContextId) -> Result<(), String> {
        self.registerRequestByContextId(request, context)
    }
    fn useLogger(&self, logger: Option<nest_common::contracts::http_error::LogSink>) {
        self.useLogger(logger)
    }
    fn useLoggerService(&self, logger: std::sync::Arc<dyn nest_common::LoggerService>) {
        self.useLoggerService(logger)
    }
    fn useLogLevels(&self, levels: Vec<nest_common::LogLevel>) {
        self.useLogLevels(levels)
    }
    fn flushLogs(&self) { self.flushLogs() }
    fn enableShutdownHooks(&self, signals: &[nest_common::ShutdownSignal]) -> Result<ApplicationFuture<'static, ()>, String> {
        Ok(Box::pin(self.enableShutdownHooks(signals)?))
    }
    fn enableShutdownHooksWithOptions(
        &self, signals:&[nest_common::ShutdownSignal], options:nest_common::ShutdownHooksOptions,
    )->Result<ApplicationFuture<'static,()>,String>{
        if options.useProcessExit {
            Ok(Box::pin(self.enableShutdownHooksWithExit(signals, |code| std::process::exit(code))?))
        }else{
            Ok(Box::pin(self.enableShutdownHooks(signals)?))
        }
    }
    fn init(&self) -> ApplicationFuture<'_, &Self> {
        Box::pin(async move { self.init().await?; Ok(self) })
    }
    fn get(
        &self,
        token: &InjectionToken,
        options: Option<GetOrResolveOptions>,
    ) -> Result<InstanceResult, String> {
        self.get(token, options)
    }
    fn close(&self, signal: Option<String>) -> ApplicationFuture<'_, ()> {
        Box::pin(self.close(signal))
    }
}
impl INestApplication for NestApplication {
    type Context = NestApplicationContext;
    type Adapter = dyn AbstractHttpAdapter;
    type SocketAdapter = dyn NativeWebSocketAdapter;
    type Transport = dyn NativeTransport;
    type ConnectedTransport = crate::ConnectedMicroservice;
    fn r#use(&self, middleware: Vec<nest_common::contracts::middleware::Middleware>) -> Result<&Self, String> {
        self.useMiddleware(middleware).map(|_|self)
    }
    fn enableCors(&self, options: nest_common::CorsOptions) -> Result<(), String> {
        self.enableCors(options)
    }
    fn enableCsrfProtection(&self, options: nest_common::CsrfProtectionOptions) -> Result<&Self, String> {
        self.enableCsrfProtection(options)
    }
    fn useSecurityHeaders(&self, options: &nest_common::SecurityHeadersOptions) -> Result<&Self, String> {
        self.useSecurityHeaders(options)
    }
    fn useWebSocketAdapter(&self, adapter: Arc<Self::SocketAdapter>) -> Result<&Self, String> {
        self.useWebSocketAdapter(adapter)
    }
    fn connectMicroservice(&self, name: &str, driver: Arc<Self::Transport>, options: Option<nest_common::NestHybridApplicationOptions>) -> Result<Self::ConnectedTransport, String> {
        match options {
            Some(options) => self.connectMicroserviceWithOptions(name, driver, options),
            None => self.connectMicroservice(name, driver),
        }
    }
    fn getMicroservices(&self) -> Vec<Self::ConnectedTransport> { self.getMicroservices() }
    fn getHttpServer(&self) -> Option<Instance> { self.getPlatformHttpServer() }
    fn startAllMicroservices(&self) -> ApplicationFuture<'_, &Self> {
        Box::pin(async move { self.startAllMicroservices().await?; Ok(self) })
    }
    fn getHttpAdapter(&self) -> Arc<Self::Adapter> { self.getHttpAdapter() }
    fn getUrl(&self) -> ApplicationFuture<'_, String> { Box::pin(self.getUrl()) }
    fn setGlobalPrefix(&self, prefix: &str) -> &Self { self.setGlobalPrefix(prefix) }
    fn enableVersioning(&self, options: nest_common::contracts::application_options::VersioningOptions) -> &Self {
        self.enableVersioning(options)
    }
    fn useGlobalGuards(&self, guards: Vec<nest_common::contracts::guard::Guard>) -> &Self { self.useGlobalGuards(guards) }
    fn useGlobalPipes(&self, pipes: Vec<nest_common::contracts::pipe::PipeTransform>) -> &Self { self.useGlobalPipes(pipes) }
    fn useGlobalInterceptors(&self, interceptors: Vec<nest_common::contracts::interceptor::NestInterceptor>) -> &Self {
        self.useGlobalInterceptors(interceptors)
    }
    fn useGlobalFilters(&self, filters: Vec<nest_common::contracts::exception_filter::ExceptionFilterMetadata>) -> &Self {
        self.useGlobalFilters(filters)
    }
    fn getApplicationContext(&self) -> &Self::Context {
        self.getApplicationContext()
    }
    fn setGlobalPrefixWithOptions(&self,prefix:&str,options:nest_common::GlobalPrefixOptions)->&Self {
        self.setGlobalPrefixWithOptions(prefix,options)
    }
    fn listenWithHost<'a>(&'a self,port:u16,host:&'a str)->ApplicationFuture<'a,SocketAddr>{
        Box::pin(self.listenWithHost(port,host))
    }
    fn init(&self) -> ApplicationFuture<'_, &Self> {
        Box::pin(async move { self.init().await?; Ok(self) })
    }
    fn listen(&self, port: u16) -> ApplicationFuture<'_, SocketAddr> {
        Box::pin(self.listen(port))
    }
    fn close(&self) -> ApplicationFuture<'_, ()> {
        Box::pin(self.close())
    }
}
fn shared_instances<T: Send + Sync + 'static>(values: Vec<T>) -> Vec<Instance> {
    values.into_iter().map(|value| Arc::new(value) as Instance).collect()
}
impl INestMicroservice for NativeMicroservice {
    type Context = NestApplicationContext;
    type Transport = dyn NativeTransport;
    type SocketAdapter = dyn NativeWebSocketAdapter;
    fn on(&self, event: &str, callback: nest_common::interfaces::TransportEventCallback) -> Result<(), String> {
        self.on(event, callback)
    }
    fn getTransportServer(&self) -> Arc<Self::Transport> { self.getTransportServer() }
    fn unwrap(&self) -> Instance { self.unwrap() }
    fn useWebSocketAdapter(&self, adapter: Arc<Self::SocketAdapter>) -> &Self {
        self.getApplicationContext().applicationConfig().setIoAdapter(Arc::new(adapter));
        self
    }
    fn useGlobalFilters(&self, filters: Vec<nest_common::contracts::external_filter::ExternalFilterMetadata>) -> Result<&Self, String> {
        self.getApplicationContext().applicationConfig().useGlobalFilters(shared_instances(filters)).map(|_| self).map_err(|e| e.to_string())
    }
    fn useGlobalGuards(&self, guards: Vec<nest_common::contracts::guard::Guard>) -> Result<&Self, String> {
        self.getApplicationContext().applicationConfig().useGlobalGuards(shared_instances(guards)).map(|_| self).map_err(|e| e.to_string())
    }
    fn useGlobalPipes(&self, pipes: Vec<nest_common::contracts::pipe::PipeTransform>) -> Result<&Self, String> {
        self.getApplicationContext().applicationConfig().useGlobalPipes(shared_instances(pipes)).map(|_| self).map_err(|e| e.to_string())
    }
    fn useGlobalInterceptors(&self, interceptors: Vec<nest_common::contracts::interceptor::NestInterceptor>) -> Result<&Self, String> {
        self.getApplicationContext().applicationConfig().useGlobalInterceptors(shared_instances(interceptors)).map(|_| self).map_err(|e| e.to_string())
    }
    fn registerPreRequestHook(&self, hooks: Vec<nest_common::PreRequestHook>) -> &Self {
        self.getApplicationContext().applicationConfig().registerPreRequestHook(shared_instances(hooks));
        self
    }
    fn getApplicationContext(&self) -> &Self::Context {
        self.getApplicationContext()
    }
    fn listen(&self) -> ApplicationFuture<'_, ()> {
        Box::pin(self.listen())
    }
    fn close(&self) -> ApplicationFuture<'_, ()> {
        Box::pin(self.close())
    }
}

impl ITransportServer<NestApplicationContext> for dyn NativeTransport {
    fn start(&self, context: NestApplicationContext) -> StreamFuture {
        NativeTransport::start(self, context)
    }
    fn stop(&self) -> StreamFuture {
        NativeTransport::stop(self)
    }
}
impl WebSocketLifecycle<NestApplicationContext, Arc<ApplicationConfig>, Arc<dyn AbstractHttpAdapter>>
    for dyn NativeWebSocketAdapter
{
    fn rejectClients(&self) -> Result<(), String> {
        NativeWebSocketAdapter::rejectClients(self)
    }
    fn register(
        &self,
        context: NestApplicationContext,
        config: Arc<ApplicationConfig>,
        server: Arc<dyn AbstractHttpAdapter>,
    ) -> StreamFuture {
        NativeWebSocketAdapter::register(self, context, config, server)
    }
    fn acceptClients(&self) -> Result<(), String> {
        NativeWebSocketAdapter::acceptClients(self)
    }
    fn close(&self) -> StreamFuture {
        NativeWebSocketAdapter::close(self)
    }
}

impl MiddlewareConsumer for MiddlewareBuilder {
    type Entry = MiddlewareEntry;
    type Config<'a> = ConfigProxy<'a>;
    fn apply(&mut self, middleware: impl IntoIterator<Item=Self::Entry>) -> Self::Config<'_> {
        self.applyEntries(middleware.into_iter().collect())
    }
}
impl<'a> MiddlewareConfigProxy for ConfigProxy<'a> {
    type Result = &'a mut MiddlewareBuilder;
    fn exclude(self, routes: impl IntoRoutes) -> Self {
        self.exclude(routes)
    }
    fn forRoutes(self, routes: impl IntoRoutes) -> Result<Self::Result, String> {
        self.forRoutes(routes)
    }
}
impl nest_common::NestModule<MiddlewareBuilder, ModuleRef> for dyn NestModule {
    fn configure(&self, consumer: &mut MiddlewareBuilder, module: ModuleRef) -> Result<(), String> {
        NestModule::configure(self, consumer, module)
    }
}
