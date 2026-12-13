use crate::{
    helpers::messages::{MODULE_INIT_MESSAGE, shortClassName},
    injector::{
        container::{ContextOptions, NestContainer},
        injector::Injector,
        instance_loader::InstanceLoader,
    },
    interfaces::{
        module_definition_interface::{IntoModuleDefinition, ModuleDefinition}, module_override_interface::ModuleOverride,
    },
    nest_application_context::NestApplicationContext,
    scanner::DependenciesScanner,
};
use std::sync::Arc;
pub type IEntryNestModule = ModuleDefinition;
pub struct BootstrapOverride {
    pub token: crate::injector::instance_wrapper::InjectionToken,
    pub provider: crate::injector::instance_wrapper::ProviderOverride,
    pub isProvider: bool,
}
pub type BootstrapMocker = Arc<
    dyn Fn(
            &crate::injector::instance_wrapper::InjectionToken,
        ) -> Option<crate::injector::instance_wrapper::Instance>
        + Send
        + Sync,
>;

#[derive(Default)]
pub struct BootstrapOverrides {
    pub providers: Vec<BootstrapOverride>,
    pub mocker: Option<BootstrapMocker>,
}
#[derive(Clone)]
pub struct NestFactoryOptions {
    /// Abort on initialization failure by default, as in NestJS.
    pub abortOnError: bool,
    /// Optional integration loader. It must not open broker connections.
    pub microservicesLoader: Option<Arc<dyn Fn() -> crate::adapters::StreamFuture + Send + Sync>>,
    pub moduleLoaders: crate::NativeModuleLoaders,
    /// Explicit Nest-style process-wide configuration. context.logger remains
    /// the isolated sink for applications sharing an embedded host.
    pub logger: Option<Arc<dyn nest_common::LoggerService>>,
    pub forceConsole: bool,
    pub bufferLogs: bool,
    pub context: ContextOptions,
    pub workers: usize,
    pub cookies: Option<crate::helpers::cookies::cookie_signer::CookieOptions>,
    pub cors: nest_common::CorsSetting,
    pub bodyParser: bool,
    pub rawBody: bool,
    pub routeConflictPolicy: Option<nest_common::RouteConflictPolicy>,
    pub routeResolutionStrategy: Option<nest_common::RouteResolutionStrategy>,
    pub overrides: Vec<ModuleOverride>,
}
impl NestFactoryOptions {
    /// NestJS CLI-style startup. Initialization errors can abort the process.
    pub fn standalone() -> Self {
        Self::default()
    }
    pub fn embedded() -> Self {
        Self { abortOnError: false, ..Self::default() }
    }
}
impl Default for NestFactoryOptions {
    fn default() -> Self {
        Self {
            abortOnError: true,
            microservicesLoader: None,
            moduleLoaders: Default::default(),
            logger: None,
            forceConsole: false,
            bufferLogs: false,
            context: ContextOptions::default(),
            workers: std::thread::available_parallelism().map_or(1, usize::from),
            overrides: Vec::new(),
            cookies: None,
            cors: Default::default(),
            bodyParser: true,
            rawBody: false,
            routeConflictPolicy: None,
            routeResolutionStrategy: None,
        }
    }
}
struct BootstrapCleanup {
    context: Arc<std::sync::Mutex<Option<NestApplicationContext>>>,
    adapter: Option<Arc<dyn crate::adapters::AbstractHttpAdapter>>,
    armed: bool,
}
impl BootstrapCleanup {
    fn new(adapter: Option<Arc<dyn crate::adapters::AbstractHttpAdapter>>) -> Self {
        Self {
            context: Default::default(),
            adapter,
            armed: true,
        }
    }
    fn set(&self, context: NestApplicationContext) {
        *self.context.lock().unwrap() = Some(context);
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for BootstrapCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let context = self.context.lock().unwrap().clone();
        let adapter = self.adapter.clone();
        if context.is_none() && adapter.is_none() {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            // Cancelling a bootstrap future must not silently abandon acquired
            // resources. Runtime shutdown can still terminate pending cleanup;
            // explicit close is required for deterministic completion.
            runtime.spawn(async move {
                if let Some(context) = context {
                    let _ = context.close(None).await;
                }
                if let Some(adapter) = adapter {
                    let _ =
                        crate::helpers::rethrow::invoke_callback(|| adapter.beforeClose()).await;
                    let _ = crate::helpers::rethrow::invoke_callback(|| adapter.close()).await;
                }
            });
        }
    }
}
type BootstrapDisposer<T> =
    Box<dyn FnOnce(T) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send>;

/// A successfully bootstrapped app belongs to the caller only once it has
/// accepted the result. Dropping an unclaimed result must release its resources.
/// This also handles the race where the caller is cancelled after the worker
/// finished but before its JoinHandle result was observed.
struct BootstrapDelivery<T: Send + 'static> {
    value: Option<T>,
    cleanup: Option<BootstrapDisposer<T>>,
    runtime: tokio::runtime::Handle,
}
impl<T: Send + 'static> BootstrapDelivery<T> {
    fn claim(mut self) -> T {
        self.cleanup.take();
        self.value
            .take()
            .expect("bootstrap delivery is claimed once")
    }
}
impl<T: Send + 'static> Drop for BootstrapDelivery<T> {
    fn drop(&mut self) {
        if let (Some(value), Some(cleanup)) = (self.value.take(), self.cleanup.take()) {
            self.runtime.spawn(async move {
                cleanup(value).await;
            });
        }
    }
}
async fn owned_bootstrap<T, F, C, Fut>(operation: F, cleanup: C) -> Result<T, String>
where
    T: Send + 'static,
    F: std::future::Future<Output = Result<T, String>> + Send + 'static,
    C: FnOnce(T) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return operation.await;
    };
    let owner = runtime.clone();
    let delivery = runtime
        .spawn(async move {
            operation.await.map(|value| BootstrapDelivery {
                value: Some(value),
                cleanup: Some(Box::new(move |value| Box::pin(cleanup(value)))),
                runtime: owner,
            })
        })
        .await
        .map_err(|error| format!("bootstrap worker failed: {error}"))??;
    Ok(delivery.claim())
}

pub struct NestFactoryStatic;
pub type NestFactory = NestFactoryStatic;
impl NestFactoryStatic {
    pub fn setAbortOnError(options: &mut NestFactoryOptions, enabled: bool) {
        options.abortOnError = enabled;
    }
    /// Construct providers and apply test overrides before initialization hooks.
    pub async fn compileModule<Kind>(
        module: impl IntoModuleDefinition<Kind>,
        options: NestFactoryOptions,
        overrides: BootstrapOverrides,
    ) -> Result<NestApplicationContext, String> {
        let definition = ModuleDefinition::from_import(module);
        owned_bootstrap(
            async move { Self::initializeWithOverrides(&definition, options, None, overrides).await },
            |context| async move { let _ = context.close(None).await; },
        ).await
    }

    pub async fn createApplicationContext<Kind>(
        module: impl IntoModuleDefinition<Kind>,
        options: NestFactoryOptions,
    ) -> Result<NestApplicationContext, String> {
        let definition = ModuleDefinition::from_import(module);
        owned_bootstrap(
            async move { Self::create_context_inner(&definition, options).await },
            |context| async move {
                let _ = context.close(None).await;
            },
        )
        .await
    }
    async fn create_context_inner(
        module: &IEntryNestModule,
        options: NestFactoryOptions,
    ) -> Result<NestApplicationContext, String> {
        let app = Self::initialize(module, options).await?;
        let mut cleanup_guard = BootstrapCleanup::new(None);
        cleanup_guard.set(app.clone());
        if let Err(error) = app.init().await {
            // The caller never receives the failed context. Release resources
            // already acquired by successfully constructed providers.
            if let Err(cleanup) = app.close(None).await {
                app.container().logger().log(format!(
                    "Application cleanup after failed initialization: {cleanup}"
                ));
            }
            cleanup_guard.disarm();
            return Err(error);
        }
        cleanup_guard.disarm();
        Ok(app)
    }
    pub async fn create<Kind>(
        module: impl IntoModuleDefinition<Kind>,
        options: NestFactoryOptions,
        adapter: Arc<dyn crate::adapters::AbstractHttpAdapter>,
    ) -> Result<crate::nest_application::NestApplication, String> {
        Self::createWithAdapter(module, options, crate::HttpAdapterBinding::new(adapter)).await
    }
    pub async fn createWithAdapter<Kind>(
        module: impl IntoModuleDefinition<Kind>,
        options: NestFactoryOptions,
        binding: crate::HttpAdapterBinding,
    ) -> Result<crate::nest_application::NestApplication, String> {
        if binding.server.is_some() && (binding.instance.ownsHttpServer()
            || !binding.instance.supportsNetworkTransport() || binding.instance.getHttpServer().is_some())
        {
            return Err("native server requires an adapter using the Core transport".into());
        }
        let definition = ModuleDefinition::from_import(module);
        owned_bootstrap(
            async move { Self::create_http_inner(&definition, options, binding).await },
            |app| async move {
                let _ = app.close().await;
            },
        )
        .await
    }
    async fn create_http_inner(
        module: &IEntryNestModule,
        options: NestFactoryOptions,
        binding: crate::HttpAdapterBinding,
    ) -> Result<crate::nest_application::NestApplication, String> {
        let crate::HttpAdapterBinding { instance: adapter, server } = binding;
        let http_options = nest_common::NestApplicationOptions {
            cookies: options.cookies.clone(),
            cors: options.cors.clone(),
            bodyParser: options.bodyParser,
            rawBody: options.rawBody,
            routeConflictPolicy: options.routeConflictPolicy,
            routeResolutionStrategy: options.routeResolutionStrategy,
            ..Default::default()
        };
        let loader = options.microservicesLoader.clone();
        let modules = options.moduleLoaders.clone();
        let abort_on_error = options.abortOnError;
        let context = Self::initializeWithAdapter(module, options, Some(adapter.clone())).await?;
        let mut cleanup = BootstrapCleanup::new(Some(adapter.clone()));
        cleanup.set(context.clone());
        let result = crate::helpers::rethrow::invoke_callback(|| async {
            let app = crate::nest_application::NestApplication::newWithOptions(
                context.clone(), adapter.clone(), http_options, server, modules, loader.clone(),
            );
            app.preloadLazyPackages(loader).await;
            app
        }).await;
        if let Err(error) = &result {
            Self::cleanupFailedBootstrap(context.container(), &context).await;
            let _ = crate::helpers::rethrow::invoke_callback(|| adapter.beforeClose()).await;
            let _ = crate::helpers::rethrow::invoke_callback(|| adapter.close()).await;
            Self::handleInitializationError(context.container(), error);
            if abort_on_error {
                std::process::abort();
            }
        }
        cleanup.disarm();
        result
    }
    /// Create a standalone microservice around a caller-supplied native driver.
    pub async fn createMicroservice<Kind>(
        module: impl IntoModuleDefinition<Kind>,
        options: NestFactoryOptions,
        driver: Arc<dyn crate::NativeTransport>,
    ) -> Result<crate::NativeMicroservice, String> {
        let definition = ModuleDefinition::from_import(module);
        owned_bootstrap(
            async move {
                let context = Self::initialize(&definition, options).await?;
                match crate::NativeMicroservice::new(context.clone(), driver) {
                    Ok(service) => Ok(service),
                    Err(error) => {
                        let _ = context.close(None).await;
                        Err(error)
                    }
                }
            },
            |service| async move {
                let _ = service.close().await;
            },
        )
        .await
    }
    /// Native HTTP factory, keeping the same scanner/container/application flow.
    pub async fn createHttp<Kind>(
        module: impl IntoModuleDefinition<Kind>,
        options: NestFactoryOptions,
    ) -> Result<crate::NestApplication, String> {
        Self::create(module, options, Self::createHttpAdapter()).await
    }
    pub fn createHttpAdapter() -> Arc<dyn crate::adapters::AbstractHttpAdapter> {
        Arc::new(crate::adapters::HyperHttpAdapter)
    }
    pub(crate) async fn initialize(
        module: &IEntryNestModule,
        options: NestFactoryOptions,
    ) -> Result<NestApplicationContext, String> {
        Self::initializeWithAdapter(module, options, None).await
    }
    async fn initializeWithAdapter(
        module: &IEntryNestModule,
        options: NestFactoryOptions,
        adapter: Option<Arc<dyn crate::adapters::AbstractHttpAdapter>>,
    ) -> Result<NestApplicationContext, String> {
        Self::initializeWithOverrides(module, options, adapter, BootstrapOverrides::default()).await
    }
    fn registerLoggerConfiguration(options: &mut NestFactoryOptions) {
        if let Some(logger) = options.logger.clone() {
            nest_common::Logger::overrideLogger(Some(logger));
        } else if options.forceConsole {
            nest_common::Logger::overrideLogger(Some(Arc::new(nest_common::ConsoleLogger::new(
                nest_common::ConsoleLoggerOptions { forceConsole: true, ..Default::default() },
            ))));
        } else if !options.bufferLogs {
            return;
        }
        // One buffer for framework and provider messages keeps their original order.
        options.context.logger.sink = Some(NestApplicationContext::commonSink());
        if options.bufferLogs || options.context.logger.bufferLogs {
            options.context.logger.bufferLogs = false;
            nest_common::Logger::attachBuffer();
        }
    }
    async fn initializeWithOverrides(
        module: &IEntryNestModule,
        mut options: NestFactoryOptions,
        adapter: Option<Arc<dyn crate::adapters::AbstractHttpAdapter>>,
        overrides: BootstrapOverrides,
    ) -> Result<NestApplicationContext, String> {
        Self::registerLoggerConfiguration(&mut options);
        let container = Arc::new(NestContainer::new(None, options.context.clone()));
        let abort_on_error = options.abortOnError;
        let mut cleanup = BootstrapCleanup::new(adapter.clone());
        let result = Self::initialize_container(
            module,
            options,
            adapter.clone(),
            container.clone(),
            &cleanup,
            overrides,
        )
        .await;
        if let Err(error) = &result {
            if let Some(adapter) = adapter {
                let before = crate::helpers::rethrow::invoke_callback(|| adapter.beforeClose())
                    .await
                    .and_then(|v| v);
                let close = crate::helpers::rethrow::invoke_callback(|| adapter.close())
                    .await
                    .and_then(|v| v);
                for cleanup in [before, close] {
                    if let Err(cleanup) = cleanup {
                        container
                            .logger()
                            .log(format!("Adapter cleanup after failed bootstrap: {cleanup}"));
                    }
                }
            }
            Self::handleInitializationError(&container, error);
            if abort_on_error {
                std::process::abort();
            }
        }
        cleanup.disarm();
        result
    }
    async fn cleanupFailedBootstrap(
        container: &Arc<NestContainer>,
        context: &NestApplicationContext,
    ) {
        if let Err(error) = context.close(None).await {
            container
                .logger()
                .log(format!("Cleanup after failed bootstrap: {error}"));
        }
    }
    fn handleInitializationError(container: &NestContainer, error: &str) {
        container
            .logger()
            .log(format!("NestFactory initialization failed: {error}"));
        container.logger().flushLogsIfAutoFlushEnabled();
    }
    async fn initialize_container(
        module: &IEntryNestModule,
        options: NestFactoryOptions,
        adapter: Option<Arc<dyn crate::adapters::AbstractHttpAdapter>>,
        container: Arc<NestContainer>,
        cleanup: &BootstrapCleanup,
        overrides: BootstrapOverrides,
    ) -> Result<NestApplicationContext, String> {
        if let Some(cookies) = options.cookies {
            let signer = crate::helpers::cookies::cookie_signer::CookieSigner::new(cookies.secret)?;
            container
                .applicationConfig()
                .setCookieSigner(Some(Arc::new(signer)));
        }
        if let Some(adapter) = adapter {
            container.setHttpAdapter(Arc::new(adapter.clone()));
            // Platform initialization precedes scanner/provider creation, as in
            // upstream NestFactory. init() must be idempotent: the application
            // also initializes its adapter after applying application options.
            crate::helpers::rethrow::invoke_callback(|| adapter.init()).await??;
        }
        container.logger().log("Starting Nest application...");
        let scanner = DependenciesScanner::new(container.clone());
        let inspector = container
            .contextOptions()
            .snapshot
            .then(|| crate::inspector::GraphInspector::new(container.clone()));
        let root = match scanner.scan(module, &options.overrides).await {
            Ok(root) => root,
            Err(error) => {
                if let Some(i) = &inspector {
                    // Scanner rolled back newly registered modules; record the cause.
                    i.registerPartial(crate::inspector::interfaces::serialized_graph_metadata_interface::GraphCause::Unknown{error:error.clone()});
                }
                return Err(error);
            }
        };
        let mut cleanup_context = NestApplicationContext::new_for_bootstrap(container.clone(), root);
        cleanup_context.abortOnError = options.abortOnError;
        cleanup.set(cleanup_context.clone());
        for entry in overrides.providers {
            if let Err(error) =
                container.try_replace(&entry.token, entry.provider, entry.isProvider)
            {
                Self::cleanupFailedBootstrap(&container, &cleanup_context).await;
                return Err(error);
            }
        }
        let injector = Injector::new(container.clone());
        if let Some(mocker) = overrides.mocker
            && let Err(error) = injector.installMocks(mocker.as_ref()).await
        {
            Self::cleanupFailedBootstrap(&container, &cleanup_context).await;
            return Err(error);
        }
        let mut loader = InstanceLoader::new(container.clone(), injector, options.workers);
        let logger_container = container.clone();
        loader.setLogger(Some(Arc::new(move |name| {
            logger_container
                .logger()
                .log(MODULE_INIT_MESSAGE(shortClassName(name)));
        })));
        if let Err(error) = loader.createInstancesOfDependencies(None).await {
            Self::cleanupFailedBootstrap(&container, &cleanup_context).await;
            return Err(error);
        }
        if let Err(error) = scanner.applyApplicationProviders() {
            if let Some(i) = &inspector {
                i.inspectModules(None);
                i.registerPartial(crate::inspector::interfaces::serialized_graph_metadata_interface::GraphCause::Unknown { error: error.clone() });
            }
            Self::cleanupFailedBootstrap(&container, &cleanup_context).await;
            return Err(error);
        }
        cleanup_context.printInPreviewModeWarning();
        Ok(cleanup_context)
    }
}
