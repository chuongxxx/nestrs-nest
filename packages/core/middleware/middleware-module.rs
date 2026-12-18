use super::{
    builder::{Middleware, MiddlewareFuture, MiddlewareNext},
    container::MiddlewareContainer,
    resolver::MiddlewareResolver,
};
use crate::{
    adapters::{HttpRequest, ResponseRef},
    exceptions::base_exception_filter::HttpError,
};
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};
pub(crate) struct MiddlewareSnapshot {
    pub(crate) served:
        Option<Arc<[crate::router::interfaces::resolved_route_interface::ResolvedRoute]>>,
    global: Vec<Middleware>,
    configured: Arc<[super::builder::MiddlewareConfiguration]>,
}
#[derive(Default)]
pub struct MiddlewareModule {
    pub container: MiddlewareContainer,
    global: std::sync::RwLock<Vec<Middleware>>,
}
impl MiddlewareModule {
    pub fn forContainer(container: &Arc<crate::injector::container::NestContainer>) -> Self {
        Self {
            container: MiddlewareContainer::new(container),
            ..Default::default()
        }
    }
    pub(crate) fn warnAboutFilterClasses<T: 'static>(
        container: &crate::injector::container::NestContainer,
        classes: Vec<String>,
    ) {
        if classes.is_empty()
            || !container
                .warnedMiddlewareFilters
                .lock()
                .unwrap()
                .insert(std::any::TypeId::of::<T>())
        {
            return;
        }
        let names = classes
            .iter()
            .map(|name| format!("\"{name}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let middleware = std::any::type_name::<T>()
            .rsplit("::")
            .next()
            .unwrap_or_default();
        container.logger().warn(format!(
            "The exception filter classes {names} bound to the \"{middleware}\" middleware with @UseFilters() are not applied to it: a middleware only applies filter instances, such as @UseFilters(new {}()). Pass instances, or register the filters globally.",classes[0]
        ));
    }
    pub fn new() -> Self {
        Self::default()
    }
    /// Unconditional application middleware runs before module-bound middleware.
    pub fn useMiddleware(&self, middleware: Vec<Middleware>) {
        self.global.write().unwrap().extend(middleware);
    }
    pub(crate) fn globalCount(&self) -> usize {
        self.global.read().unwrap().len()
    }
    /// Wire parsing has already produced an error, but middleware registered
    /// before the parser still runs in its original order. Never invoke module
    /// middleware or controllers on this path.
    pub(crate) async fn executeBeforeParser(
        &self,
        mut snapshot: MiddlewareSnapshot,
        count: usize,
        req: Arc<HttpRequest>,
        res: ResponseRef,
        error: HttpError,
    ) -> Result<(), HttpError> {
        snapshot.global.truncate(count);
        let terminal: MiddlewareNext = Arc::new(move || {
            let error = error.clone();
            Box::pin(async move { Err(error) })
        });
        let chain = Self::bindHandler(Arc::from(snapshot.global), 0, req, res, terminal);
        crate::helpers::rethrow::invoke_callback(|| chain())
            .await
            .map_err(HttpError::Unknown)?
    }
    /// Build complete generated configuration before publishing anything. Stable order:
    /// global modules first, then distance, then original module registration order.
    fn ensureSyncHooks(
        &self,
        container: &crate::injector::container::NestContainer,
    ) -> Result<(), String> {
        let _guard = container.tryGraphRead()?;
        if container.getModules().entries().iter().any(|(key, _)| {
            container
                .metadata(key)
                .is_some_and(|m| m.asyncMiddlewareConfigurer.is_some())
        }) {
            return Err("async configure hook requires loadMiddlewareConfigurationAsync".into());
        }
        Ok(())
    }
    pub fn loadMiddlewareConfiguration(
        &self,
        container: &Arc<crate::injector::container::NestContainer>,
    ) -> Result<super::container::ModuleConfigurations, String> {
        self.ensureSyncHooks(container)?;
        use futures_util::FutureExt;
        self.loadFromContainer(container, false)
            .now_or_never()
            .ok_or("pending configure hook requires loadMiddlewareConfigurationAsync")?
    }
    pub async fn loadMiddlewareConfigurationAsync(
        &self,
        container: &Arc<crate::injector::container::NestContainer>,
    ) -> Result<super::container::ModuleConfigurations, String> {
        self.loadFromContainer(container, true).await
    }
    async fn loadFromContainer(
        &self,
        container: &Arc<crate::injector::container::NestContainer>,
        initialize: bool,
    ) -> Result<super::container::ModuleConfigurations, String> {
        let adapter = container
            .getHttpAdapterRef()
            .and_then(|value| {
                value
                    .downcast_ref::<Arc<dyn crate::adapters::AbstractHttpAdapter>>()
                    .cloned()
            })
            .unwrap_or_else(|| Arc::new(crate::adapters::MemoryHttpAdapter));
        let routes = crate::router::routes_resolver::RoutesResolver::new(
            container.applicationConfig(),
            adapter.clone(),
        )
        .resolveModuleRoutes(container)?;
        self.loadMiddlewareConfigurationForMatching(
            container,
            &routes,
            adapter.getRouteMatchingOptions(),
            adapter.getSecurityRouteMatchingOptions(),
            initialize,
        )
        .await
        .map(|(configs, _)| configs)
    }
    pub fn loadMiddlewareConfigurationForRoutes(
        &self,
        container: &Arc<crate::injector::container::NestContainer>,
        routes: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
    ) -> Result<super::container::ModuleConfigurations, String> {
        self.ensureSyncHooks(container)?;
        use futures_util::FutureExt;
        self.loadMiddlewareConfigurationForMatching(
            container,
            routes,
            Default::default(),
            crate::adapters::HttpSecurityRouteMatchingOptions {
                ignoreTrailingSlash: true,
                maxParamLength: None,
            },
            false,
        )
        .now_or_never()
        .ok_or("pending configure hook requires async initialization")?
        .map(|(configs, _)| configs)
    }
    pub(crate) async fn loadMiddlewareConfigurationForMatching(
        &self,
        container: &Arc<crate::injector::container::NestContainer>,
        routes: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
        matching: crate::adapters::HttpRouteMatchingOptions,
        pathOptions: crate::adapters::HttpSecurityRouteMatchingOptions,
        initialize: bool,
    ) -> Result<
        (
            super::container::ModuleConfigurations,
            std::collections::HashMap<String, usize>,
        ),
        String,
    > {
        let _graph = container.tryGraphRead()?;
        let preview = container.contextOptions().preview;
        // Configure in discovery order. Only the final registration is sorted.
        // Build the controller index once, lazily, even for many modules.
        let template = std::sync::OnceLock::new();
        let mut modules = container.getModules().entries();
        let mut configs = std::collections::HashMap::new();
        let template = &template;
        let injector = crate::injector::injector::Injector::new(container.clone());
        let resolver = MiddlewareResolver::new(&self.container, &injector);
        let resolver = &resolver;
        let tasks = modules.iter().map(|(key, module)| async move {
            let loaded=self.loadConfiguration(container, key, module, || {
                template
                    .get_or_init(|| {
                        super::builder::MiddlewareBuilder::forApplicationWithRoutes(
                            container.applicationConfig(),
                            routes,
                        )
                        .withDeclaredControllers(container)
                        .withHttpAdapter(container.getHttpAdapterRef().and_then(|value| {
                            value
                                .downcast_ref::<Arc<dyn crate::adapters::AbstractHttpAdapter>>()
                                .cloned()
                        }))
                        .withCaseSensitivity(matching.caseSensitive)
                    })
                    .forModule()
            }).await;
            let loaded = match loaded {
                Err(error) if preview => {
                    container.logger().warn(format!(
                        "Warning! Middleware configuration for {} unavailable in preview mode: {error}",
                        module.name()
                    ));
                    return Ok::<_,String>(None);
                }
                other => other?,
            };
            if initialize && let Some(config)=&loaded {
                resolver.prepareModule(key,module,config).await?;
            }
            Ok(loaded)
        });
        // Results keep discovery order. An error cancels any unfinished hooks.
        let results = futures_util::future::try_join_all(tasks).await?;
        for ((key, _), loaded) in modules.iter().zip(results) {
            if let Some(mut config) = loaded {
                for entry in &mut config {
                    entry.forRoutes = std::mem::take(&mut entry.forRoutes)
                        .into_iter()
                        .map(|r| r.withMatchingOptions(matching).withPathOptions(pathOptions))
                        .collect();
                    entry.exclude = std::mem::take(&mut entry.exclude)
                        .into_iter()
                        .map(|r| r.withMatchingOptions(matching).withPathOptions(pathOptions))
                        .collect();
                }
                configs.insert(key.clone(), config);
            }
        }
        modules.sort_by_key(|(_, module)| {
            if module.isGlobal() {
                (false, 0)
            } else {
                (true, module.distance())
            }
        });
        let mut order = std::collections::HashMap::new();
        let mut result = Vec::new();
        for (i, (key, _)) in modules.into_iter().enumerate() {
            order.insert(key.clone(), i);
            if let Some(config) = configs.remove(&key) {
                result.push((key, config.into()));
            }
        }
        Ok((result, order))
    }
    async fn loadConfiguration(
        &self,
        container: &Arc<crate::injector::container::NestContainer>,
        key: &str,
        module: &Arc<crate::injector::module::Module>,
        builder: impl FnOnce() -> super::builder::MiddlewareBuilder,
    ) -> Result<Option<Vec<super::builder::MiddlewareConfiguration>>, String> {
        let Some(metadata) = container.metadata(key) else {
            return Ok(None);
        };
        if metadata.middlewareConfigurer.is_none() && metadata.asyncMiddlewareConfigurer.is_none() {
            return Ok(None);
        }
        let instance = module
            .instance()
            .map_err(|e| e.to_string())?
            .ok_or("middleware module instance not initialized")?;
        let mut builder = builder();
        builder.module = Some(crate::injector::module_ref::ModuleRef::new(
            container, module,
        ));
        use futures_util::FutureExt;
        let module_ref = crate::injector::module_ref::ModuleRef::new(container, module);
        let configured = std::panic::AssertUnwindSafe(async {
            match (
                metadata.asyncMiddlewareConfigurer,
                metadata.middlewareConfigurer,
            ) {
                (Some(configure), _) => configure(instance, &mut builder, module_ref).await,
                (_, Some(configure)) => configure(instance, &mut builder, module_ref),
                _ => Ok(()),
            }
        })
        .catch_unwind()
        .await
        .map_err(|_| format!("middleware configure callback panicked in module {key}"))
        .and_then(|r| r);
        if let Err(error) = configured {
            if !container.contextOptions().preview {
                return Err(error);
            }
            // Nest keeps successfully declared entries in the preview graph.
            container.logger().warn(format!(
                "Warning! Middleware configuration for {} incomplete in preview mode: {error}",
                module.name()
            ));
        }
        Ok(Some(builder.build()))
    }
    pub fn registerMiddleware(
        &self,
        moduleKey: &str,
        config: Vec<super::builder::MiddlewareConfiguration>,
    ) {
        self.container.insertConfig(config, moduleKey)
    }
    pub async fn registerRouteMiddleware(
        &self,
        req: Arc<HttpRequest>,
        res: ResponseRef,
        handler: MiddlewareNext,
    ) -> Result<(), HttpError> {
        self.registerRouteMiddlewareInContext(req, res, handler, None, None)
            .await
    }
    pub async fn registerRouteMiddlewareInContext(
        &self,
        req: Arc<HttpRequest>,
        res: ResponseRef,
        handler: MiddlewareNext,
        context: Option<&crate::ContextId>,
        versioning: Option<&crate::application_config::VersioningOptions>,
    ) -> Result<(), HttpError> {
        self.executeSnapshot(self.snapshot(), req, res, handler, context, versioning)
            .await
    }
    pub(crate) fn snapshot(&self) -> MiddlewareSnapshot {
        MiddlewareSnapshot {
            served: None,
            global: self.global.read().unwrap().clone(),
            configured: self.container.snapshot(),
        }
    }
    pub(crate) async fn executeSnapshot(
        &self,
        snapshot: MiddlewareSnapshot,
        req: Arc<HttpRequest>,
        res: ResponseRef,
        handler: MiddlewareNext,
        context: Option<&crate::ContextId>,
        versioning: Option<&crate::application_config::VersioningOptions>,
    ) -> Result<(), HttpError> {
        let mut middleware = snapshot.global;
        let configured = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            MiddlewareResolver.resolveForRoutes(
                &snapshot.configured,
                &req,
                context,
                versioning,
                snapshot.served.as_deref().unwrap_or_default(),
            )
        }))
        .map_err(|_| HttpError::Unknown("middleware resolution panicked".into()))?
        .map_err(HttpError::Unknown)?;
        middleware.extend(configured);
        let chain = Self::bindHandler(Arc::from(middleware), 0, req, res, handler);
        crate::helpers::rethrow::invoke_callback(|| chain())
            .await
            .map_err(HttpError::Unknown)?
    }
    pub(super) fn createProxy(
        callback: Middleware,
        handler: Arc<crate::exceptions::exceptions_handler::ExceptionsHandler>,
    ) -> Middleware {
        Arc::new(move |req, res, next| {
            let (callback, handler) = (callback.clone(), handler.clone());
            Box::pin(async move {
                // A downstream failure belongs to its own layer. Only a failure
                // produced by this middleware should enter its instance filters.
                let downstream = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let failed = downstream.clone();
                let forward: MiddlewareNext = Arc::new(move || {
                    let next = next.clone();
                    let failed = failed.clone();
                    Box::pin(async move {
                        let result = next().await;
                        if result.is_err() {
                            failed.store(true, Ordering::Release);
                        }
                        result
                    })
                });
                let outcome = crate::helpers::rethrow::invoke_callback(|| {
                    callback(req.clone(), res.clone(), forward)
                })
                .await
                .unwrap_or_else(|e| Err(HttpError::Unknown(e)));
                match outcome {
                    Err(error) if !downstream.load(Ordering::Acquire) => {
                        if handler
                            .invokeCustomFilters(error.clone(), req, res)
                            .await
                            .map_err(HttpError::Unknown)?
                        {
                            Ok(())
                        } else {
                            Err(error)
                        }
                    }
                    other => other,
                }
            })
        })
    }
    /// Bridge callbacks that return before invoking next (e.g. an I/O completion).
    /// Keep the request lease until the callback forwards, fails, drops its
    /// continuation, or the request is cancelled. No background runtime required.
    pub fn callback<F>(callback: F) -> Middleware
    where
        F: Fn(Arc<HttpRequest>, ResponseRef, Box<dyn FnOnce(Result<(), HttpError>) + Send>)
            + Send
            + Sync
            + 'static,
    {
        Arc::new(move |req, res, next| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let cancel = req.cancellation();
            callback(
                req,
                res.clone(),
                Box::new(move |value| {
                    let _ = tx.send(value);
                }),
            );
            Box::pin(async move {
                if res.lock().unwrap().sent {
                    return Ok(());
                }
                tokio::select! {
                    biased;
                    _=cancel.cancelled()=>Ok(()),
                    outcome=rx=>match outcome {
                        Ok(Ok(()))=>next().await,
                        Ok(Err(err))=>Err(err),
                        Err(_) if res.lock().unwrap().sent=>Ok(()),
                        Err(_)=>Err(HttpError::Unknown("middleware dropped next without sending a response".into())),
                    }
                }
            })
        })
    }
    fn bindHandler(
        middleware: Arc<[Middleware]>,
        index: usize,
        req: Arc<HttpRequest>,
        res: ResponseRef,
        handler: MiddlewareNext,
    ) -> MiddlewareNext {
        Arc::new(move || -> MiddlewareFuture {
            if let Some(current) = middleware.get(index) {
                let next = Self::bindHandler(
                    middleware.clone(),
                    index + 1,
                    req.clone(),
                    res.clone(),
                    handler.clone(),
                );
                let current = current.clone();
                let (req, res) = (req.withMiddlewareBody(), res.clone());
                Box::pin(async move {
                    // 0: active, 1: next entered, 2: middleware ended/cancelled.
                    struct NextLease(Arc<AtomicU8>, tokio::sync::watch::Sender<bool>);
                    impl Drop for NextLease {
                        fn drop(&mut self) {
                            self.0.store(2, Ordering::Release);
                            self.1.send_replace(true);
                        }
                    }
                    let state = Arc::new(AtomicU8::new(0));
                    let (tx, rx) = tokio::sync::watch::channel(false);
                    let _lease = NextLease(state.clone(), tx);
                    let response = res.clone();
                    let once: MiddlewareNext = Arc::new(move || {
                        let state = state.clone();
                        let mut expired = rx.clone();
                        let (next, response) = (next.clone(), response.clone());
                        Box::pin(async move {
                            match state.compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
                            {
                                Ok(_) => {}
                                Err(1) => {
                                    return Err(HttpError::Unknown(
                                        "middleware next called twice".into(),
                                    ));
                                }
                                Err(_) => {
                                    return Err(HttpError::Unknown(
                                        "middleware next called after completion".into(),
                                    ));
                                }
                            }
                            if response.lock().unwrap().sent {
                                return Ok(());
                            }
                            let cancelled = async move {
                                while !*expired.borrow_and_update() {
                                    if expired.changed().await.is_err() {
                                        break;
                                    }
                                }
                            };
                            tokio::select! {
                                biased;
                                _ = cancelled => Err(HttpError::Unknown("middleware continuation expired".into())),
                                result = HttpRequest::scopeMount(None,async move { next().await }) => result,
                            }
                        })
                    });
                    crate::helpers::rethrow::invoke_callback(|| current(req, res, once))
                        .await
                        .map_err(HttpError::Unknown)?
                })
            } else {
                handler()
            }
        })
    }
}
