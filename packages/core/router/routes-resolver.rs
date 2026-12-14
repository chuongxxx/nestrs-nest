use crate::{
    adapters::{AbstractHttpAdapter, HttpRequest, HttpRouterHooks, HttpValue, ResponseRef},
    application_config::ApplicationConfig,
    exceptions::base_exception_filter::HttpError,
    helpers::messages::{
        CONTROLLER_MAPPING_MESSAGE, ROUTE_MAPPED_MESSAGE, VERSIONED_CONTROLLER_MAPPING_MESSAGE,
        VERSIONED_ROUTE_MAPPED_MESSAGE, shortClassName,
    },
    injector::instance_wrapper::ContextId,
    router::{
        interfaces::{
            resolved_route_interface::ResolvedRoute,
            route_path_metadata_interface::RoutePathMetadata,
        },
        paths_explorer::RouteDefinition,
        route_path_factory::RoutePathFactory,
        router_exception_filters::RouterExceptionFilters,
        router_execution_context::RouterExecutionContext,
        router_explorer::RouterExplorer,
    },
};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};
pub struct RoutesResolver {
    config: Arc<ApplicationConfig>,
    adapter: Arc<dyn AbstractHttpAdapter>,
    explorer: RouterExplorer,
    routes: RwLock<Arc<[ResolvedRoute]>>,
    notFoundFallbacks: RwLock<Vec<super::router_proxy::RouterProxyCallback>>,
    mountedFallbacks: RwLock<Vec<(String, super::router_proxy::RouterProxyCallback)>>,
    notFoundHandler: RwLock<Option<super::router_proxy::RouterProxyCallback>>,
    errorHandler: RwLock<Option<super::router_proxy::RouterExceptionCallback>>,
    exceptionLogger: Option<crate::errors::exception_handler::LogSink>,
}
impl RoutesResolver {
    pub fn new(config: Arc<ApplicationConfig>, adapter: Arc<dyn AbstractHttpAdapter>) -> Self {
        Self {
            adapter,
            config: config.clone(),
            explorer: RouterExplorer::new(config),
            routes: RwLock::new(Arc::from([])),
            notFoundFallbacks: RwLock::new(Vec::new()),
            mountedFallbacks: RwLock::new(Vec::new()),
            notFoundHandler: RwLock::new(None),
            errorHandler: RwLock::new(None),
            exceptionLogger: None,
        }
    }
    pub fn withExceptionLogger(
        mut self,
        logger: crate::errors::exception_handler::LogSink,
    ) -> Self {
        self.exceptionLogger = Some(logger);
        self
    }
    fn baseExceptionFilter(&self) -> crate::exceptions::base_exception_filter::BaseExceptionFilter {
        let mut filter = crate::exceptions::base_exception_filter::BaseExceptionFilter::new(
            self.adapter.clone(),
        );
        if let Some(logger) = &self.exceptionLogger {
            filter = filter.withLogger(logger.clone());
        }
        filter
    }
    pub fn resolve(&self, routes: Vec<ResolvedRoute>) -> Result<(), String> {
        self.resolveWithOptions(routes, Default::default())
    }
    pub fn resolveWithOptions(
        &self,
        routes: Vec<ResolvedRoute>,
        options: super::interfaces::route_resolution_options_interface::RouteResolutionOptions,
    ) -> Result<(), String> {
        if let Some(observer) = options.onRouteResolved {
            for route in &routes {
                observer(route);
            }
        }
        if !options.deferRegistration {
            self.publishRoutes(routes, None)?;
        }
        Ok(())
    }
    pub(crate) fn publishRoutes(
        &self,
        routes: Vec<ResolvedRoute>,
        hooks: Option<&HttpRouterHooks>,
    ) -> Result<(), String> {
        let routes = self
            .explorer
            .registerRoutesForAdapter(routes, self.adapter.as_ref())?;
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match hooks {
            Some(hooks) => self.adapter.registerResolvedRoutesWithHooks(&routes, hooks),
            None => self.adapter.registerResolvedRoutes(&routes),
        }))
        .map_err(|_| "adapter route registration panicked".to_owned())??;
        let old = std::mem::replace(&mut *self.routes.write().unwrap(), routes.into());
        drop(old);
        Ok(())
    }
    pub fn registerResolvedRoute(&self, route: ResolvedRoute) -> Result<(), String> {
        loop {
            let current = self.getRoutes();
            let mut routes = current.to_vec();
            routes.push(route.clone());
            let prepared: Arc<[ResolvedRoute]> = self
                .explorer
                .registerRoutesForAdapter(routes, self.adapter.as_ref())?
                .into();
            let mut registry = self.routes.write().unwrap();
            if Arc::ptr_eq(&current, &registry) {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.adapter.registerResolvedRoutes(&prepared)
                }))
                .map_err(|_| "adapter route registration panicked".to_owned())??;
                let previous = std::mem::replace(&mut *registry, prepared);
                drop(registry);
                drop(previous);
                return Ok(());
            }
            drop(registry);
        }
    }
    /// Discover compile-time controller descriptors from the already scanned modules.
    /// Deliberately uses the same explorer and path factory as explicit routes.
    pub fn resolveModuleRoutes(
        &self,
        container: &Arc<crate::injector::container::NestContainer>,
    ) -> Result<Vec<ResolvedRoute>, String> {
        self.discoverModuleRoutes(
            container,
            &RouterExplorer::new(self.config.clone()),
            &self.config.getGlobalPrefix(),
        )
    }
    pub(crate) fn resolveModuleRoutesWithHooks(
        self: &Arc<Self>,
        container: &Arc<crate::injector::container::NestContainer>,
    ) -> Result<(Vec<ResolvedRoute>, HttpRouterHooks), String> {
        let explorer = RouterExplorer::new(self.config.clone());
        let global_prefix = self.config.getGlobalPrefix();
        RouterExceptionFilters::new(&self.config, self.exceptionLogger.as_ref())
            .warnAboutScopedGlobalFilters();
        let routes = self.discoverModuleRoutes(container, &explorer, &global_prefix)?;
        let not_found = Arc::downgrade(self);
        let on_error = not_found.clone();
        let hooks = HttpRouterHooks {
            globalPrefix: global_prefix,
            excludedRoutes: explorer.getExcludedRoutePaths(),
            notFound: Arc::new(move |request, response| {
                let resolver = not_found.upgrade();
                Box::pin(async move {
                    resolver
                        .ok_or("router has been dropped")?
                        .registerNotFoundHandler(request, response)
                        .await
                })
            }),
            onError: Arc::new(move |error, request, response| {
                let resolver = on_error.upgrade();
                Box::pin(async move {
                    resolver
                        .ok_or("router has been dropped")?
                        .registerExceptionHandler(error, request, response, None)
                        .await
                })
            }),
        };
        Ok((routes, hooks))
    }
    fn discoverModuleRoutes(
        &self,
        container: &Arc<crate::injector::container::NestContainer>,
        explorer: &RouterExplorer,
        global_prefix: &str,
    ) -> Result<Vec<ResolvedRoute>, String> {
        let graph = container.tryGraphRead()?;
        use crate::injector::module_ref::ModuleRef;
        let mut routes = Vec::new();
        let mut mapping_logs = Vec::new();
        let path_factory = RoutePathFactory::new(self.config.clone());
        let versioning = self.config.getVersioningWithDefault();
        let mounts = super::router_module::RouterModule::from_container(container)?;
        for (token, module) in container.getModules().entries() {
            let Some(metadata) = container.metadata(&token) else {
                continue;
            };
            for controller in &metadata.controllers {
                let Some(descriptor) = &controller.controller else {
                    return Err(
                        crate::errors::exceptions::UnknownRequestMappingException::new(Some(
                            &controller.registration.name,
                        ))
                        .to_string(),
                    );
                };
                let module_ref = ModuleRef::new(container, &module);
                let mut methods = (descriptor.routes)(module_ref.clone());
                if !controller.inherited_http_enhancers.is_empty() {
                    use crate::router::router_execution_context::NativeHttpEnhancers;
                    let host = &controller.registration.token;
                    for route in &mut methods {
                        let mut class = NativeHttpEnhancers::default();
                        let mut method = NativeHttpEnhancers::default();
                        for parent in &controller.inherited_http_enhancers {
                            class.append((parent.class)(&module_ref, host));
                            if let Some(factory) = parent.methods.get(&route.methodName) {
                                method.append(factory(&module_ref, host));
                            }
                        }
                        if let Some((local_class, local_method)) =
                            route.targetCallback.nativeEnhancerLayers.clone()
                        {
                            class.append(local_class);
                            method.append(local_method);
                        } else {
                            return Err(
                                "inherited HTTP enhancers require native class/method layers"
                                    .into(),
                            );
                        }
                        route.targetCallback.setNativeEnhancerLayers(
                            class,
                            method,
                            &mut route.filters,
                        );
                    }
                }
                let path = RoutePathMetadata {
                    globalPrefix: global_prefix.to_owned(),
                    ctrlPath: descriptor.paths.clone(),
                    modulePath: mounts
                        .getModulePath(module.metatype())
                        .map(|p| vec![p.to_owned()])
                        .unwrap_or_else(|| metadata.modulePath.clone()),
                    controllerVersion: descriptor.version.clone(),
                    ..Default::default()
                };
                let mut discovered = explorer.explore(&methods, &path)?;
                let controller_version = versioning.as_ref().and_then(|(_, default)| {
                    path.controllerVersion.as_deref().or(default.as_deref())
                });
                Self::appendMappingLogs(
                    &path_factory,
                    &mut mapping_logs,
                    &controller.registration.name,
                    &path,
                    controller_version,
                    versioning.is_some(),
                    &methods,
                );
                for route in &mut discovered {
                    if descriptor.hosts.is_empty() {
                        route.host = descriptor.host.clone();
                    } else {
                        if route.hostMatcher.is_some() {
                            return Err("controller declares both host list and host matcher".into());
                        }
                        *route = route.clone().withHosts(descriptor.hosts.clone())?;
                    }
                }
                let wrapper = module
                    .controllers()
                    .into_iter()
                    .find(|(token, _)| token == &controller.registration.token)
                    .map(|(_, wrapper)| wrapper);
                for route in &mut discovered {
                    route.instanceWrapper = wrapper.clone();
                    route.controllerModule = Some(module_ref.clone());
                    if container.contextOptions().snapshot
                        && let Some(wrapper) = &wrapper
                    {
                        use crate::{
                            adapters::HttpValue as V,
                            inspector::interfaces::entrypoint_interface::Entrypoint,
                        };
                        let metadata = V::Object(
                            [
                                ("path".into(), V::String(route.path.clone())),
                                ("requestMethod".into(), V::String(route.method.clone())),
                                (
                                    "version".into(),
                                    route.version.as_ref().map_or(V::Null, |v| {
                                        V::Array(
                                            v.iter()
                                                .map(|v| v.clone().map_or(V::Null, V::String))
                                                .collect(),
                                        )
                                    }),
                                ),
                                (
                                    "host".into(),
                                    if route.hostList.is_some() {
                                        V::Array(
                                            route.hosts().map(|h| V::String(h.into())).collect(),
                                        )
                                    } else {
                                        route.host.clone().map_or(V::Null, V::String)
                                    },
                                ),
                                (
                                    "methodVersion".into(),
                                    route.methodVersion.as_ref().map_or(V::Null, |v| {
                                        V::Array(
                                            v.iter()
                                                .map(|x| x.clone().map_or(V::Null, V::String))
                                                .collect(),
                                        )
                                    }),
                                ),
                                (
                                    "controllerVersion".into(),
                                    route.controllerVersion.as_ref().map_or(V::Null, |v| {
                                        V::Array(
                                            v.iter()
                                                .map(|x| x.clone().map_or(V::Null, V::String))
                                                .collect(),
                                        )
                                    }),
                                ),
                            ]
                            .into_iter()
                            .collect(),
                        );
                        route.graphEntrypoint = Some((
                            wrapper.id().into(),
                            Entrypoint {
                                id: Some(format!(
                                    "{}_{}:{}:{:?}:{:?}:{:?}",
                                    wrapper.id(),
                                    route.methodName,
                                    route.method,
                                    route.path,
                                    route.version,
                                    route.hosts().collect::<Vec<_>>()
                                )),
                                kind: "http-endpoint".into(),
                                methodName: route.methodName.clone(),
                                className: wrapper.name.clone(),
                                classNodeId: wrapper.id().into(),
                                key: route.methodName.clone(),
                                metadata,
                            },
                        ));
                    }
                }
                routes.extend(discovered);
            }
        }
        drop(graph);
        let logger = container.logger();
        for message in mapping_logs {
            logger.log(message);
        }
        Ok(routes)
    }
    fn appendMappingLogs(
        path_factory: &RoutePathFactory,
        logs: &mut Vec<String>,
        name: &str,
        metadata: &RoutePathMetadata,
        controller_version: Option<&[Option<String>]>,
        versioning_enabled: bool,
        methods: &[RouteDefinition],
    ) {
        let name = shortClassName(name);
        let mut path = metadata.clone();
        for controller_path in &metadata.ctrlPath {
            path.ctrlPath = vec![controller_path.clone()];
            path.methodPath.clear();
            for mapping in path_factory.create(&path, None) {
                logs.push(match controller_version {
                    Some(version) => VERSIONED_CONTROLLER_MAPPING_MESSAGE(name, &mapping, version),
                    None => CONTROLLER_MAPPING_MESSAGE(name, &mapping),
                });
            }
            for method in methods.iter().filter(|method| !method.path.is_empty()) {
                path.methodPath.clone_from(&method.path);
                let version = if versioning_enabled {
                    method.version.as_deref().or(controller_version)
                } else {
                    None
                };
                let request_method = &method.requestMethod;
                for mapping in path_factory.create(&path, Some(request_method)) {
                    logs.push(match version {
                        Some(version) => {
                            VERSIONED_ROUTE_MAPPED_MESSAGE(&mapping, request_method, version)
                        }
                        None => ROUTE_MAPPED_MESSAGE(&mapping, request_method),
                    });
                }
            }
        }
    }
    pub fn getRoutes(&self) -> Arc<[ResolvedRoute]> {
        self.routes.read().unwrap().clone()
    }
    pub fn resolveRoute(
        &self,
        request: &mut HttpRequest,
    ) -> Result<Option<ResolvedRoute>, HttpError> {
        let versioning = self.config.getVersioningOptions();
        self.resolveRouteWithVersioning(request, versioning.as_ref())
    }
    pub(crate) fn resolveRouteWithVersioning(
        &self,
        request: &mut HttpRequest,
        versioning: Option<&crate::application_config::VersioningOptions>,
    ) -> Result<Option<ResolvedRoute>, HttpError> {
        let routes = self.getRoutes();
        self.resolveRouteFrom(request, versioning, &routes, 0)
            .map(|(route, _)| route)
    }
    /// Continue through the immutable route table snapshot, preserving order and
    /// version selection even if another task publishes a new route table.
    pub(crate) fn resolveRouteFrom(
        &self,
        request: &mut HttpRequest,
        versioning: Option<&crate::application_config::VersioningOptions>,
        routes: &[ResolvedRoute],
        start: usize,
    ) -> Result<(Option<ResolvedRoute>, usize), HttpError> {
        let hostname = self.adapter.getRequestHostname(request);
        let matching_options = self.adapter.getRouteMatchingOptions();
        let path = crate::middleware::utils::routePath(&request.path, matching_options);
        let pathOptions = self.adapter.getSecurityRouteMatchingOptions();
        // A platform with an intrinsic specificity router publishes routes in
        // declaration order. Core dispatch must apply equivalent precedence.
        let intrinsic = (!self.adapter.isRouteOrderSensitive()).then(|| {
            super::route_specificity_sorter::RouteSpecificitySorter::sort(
                &routes.iter().collect::<Vec<_>>(),
                |r| &r.path,
            )
        });
        let ordered =
            || {
                intrinsic.iter().flatten().copied().chain(
                    routes
                        .iter()
                        .take(if intrinsic.is_none() { routes.len() } else { 0 }),
                )
            };
        request.hosts.clear();
        request.params.clear();
        let custom_versions = versioning
            .filter(|v| {
                matches!(
                    v.strategy,
                    crate::application_config::VersioningType::CustomExtractor(_)
                )
            })
            .and_then(|v| crate::middleware::utils::getRequestedVersions(request, v));
        // Custom extractors return versions ordered highest to lowest. Stable
        // sorting retains route specificity/declaration order inside a rank.
        // Ordinary routing keeps the original zero-allocation registry scan.
        let ranked = custom_versions.as_ref().map(|versions| {
            let mut candidates = ordered()
                .filter_map(|route| {
                    let rank = Self::customVersionRank(route, versions);
                    (rank != usize::MAX).then_some((rank, route))
                })
                .collect::<Vec<_>>();
            candidates.sort_by_key(|(rank, _)| *rank);
            candidates
        });
        // Explicit HEAD precedes GET fallback regardless of declaration order.
        let mut ordinal = 0usize;
        let mut too_long = false;
        for fallback in [false, true] {
            if fallback && request.method != "HEAD" {
                break;
            }
            let candidates = ranked
                .iter()
                .flatten()
                .map(|(_, route)| *route)
                .chain(ordered().take(if ranked.is_none() { routes.len() } else { 0 }));
            for route in candidates {
                let index = ordinal;
                ordinal += 1;
                if index < start {
                    continue;
                }
                let matching = if fallback {
                    route.method == "GET"
                } else {
                    route.method == request.method || route.method == "ALL"
                };
                if !matching
                    || (ranked.is_none()
                        && !crate::middleware::utils::matchesRequestedVersion(
                            request,
                            versioning,
                            &route.version,
                            false,
                        ))
                {
                    continue;
                }
                let Some(hosts) = RouterExplorer::matchHost(route, hostname.as_deref())
                    .map_err(|e| HttpError::new(400, e))?
                else {
                    continue;
                };
                let matched = route.pattern.matchesWithOptions(
                        path,
                        matching_options.caseSensitive
                            || (matching_options.caseSensitiveParamSuffix
                                && route.pattern.hasCasedTextAfterParam()),
                        pathOptions.ignoreTrailingSlash,
                        pathOptions.maxParamLength,
                    )
                    .map_err(|e| HttpError::new(400, e))?;
                if let Some(params) = matched {
                    request.params = params;
                    request.hosts = hosts;
                    return Ok((Some(route.clone()), ordinal));
                }
                // A later route (notably a wildcard) may still accept the target.
                if !too_long && pathOptions.maxParamLength.is_some_and(|n| path.len() > n) {
                    too_long = route.pattern.matchesWithOptions(path,
                        matching_options.caseSensitive || (matching_options.caseSensitiveParamSuffix
                            && route.pattern.hasCasedTextAfterParam()),
                        pathOptions.ignoreTrailingSlash, None)
                        .map_err(|e| HttpError::new(400, e))?.is_some();
                }
            }
        }
        if too_long { return Err(HttpError::new(414, "URI Too Long")); }
        Ok((None, ordinal))
    }
    fn customVersionRank(route: &ResolvedRoute, requested: &[String]) -> usize {
        let Some(declared) = &route.version else {
            return usize::MAX;
        };
        if let Some(rank) = requested
            .iter()
            .position(|v| declared.iter().flatten().any(|d| d == v))
        {
            return rank;
        }
        // A neutral-only route accepts any version, but yields to a requested
        // concrete version. A mixed neutral route matches no-version only.
        if (declared.len() == 1 && declared[0].is_none())
            || (requested.is_empty() && declared.iter().any(Option::is_none))
        {
            requested.len()
        } else {
            usize::MAX
        }
    }
    pub(crate) fn addNotFoundFallback(&self, fallback: super::router_proxy::RouterProxyCallback) {
        self.notFoundFallbacks.write().unwrap().push(fallback);
    }
    pub(crate) fn setMountedFallback(
        &self,
        prefix: String,
        handler: Option<super::router_proxy::RouterProxyCallback>,
    ) {
        let mut mounts = self.mountedFallbacks.write().unwrap();
        let old = mounts
            .iter()
            .position(|(key, _)| *key == prefix)
            .map(|index| mounts.remove(index));
        if let Some(handler) = handler {
            mounts.push((prefix, handler));
            mounts.sort_by_key(|(key, _)| std::cmp::Reverse(key.len()));
        }
        drop(mounts);
        drop(old);
    }
    pub fn setNotFoundHandler(&self, handler: Option<super::router_proxy::RouterProxyCallback>) {
        let old = std::mem::replace(&mut *self.notFoundHandler.write().unwrap(), handler);
        drop(old);
    }
    pub fn setErrorHandler(&self, handler: Option<super::router_proxy::RouterExceptionCallback>) {
        let old = std::mem::replace(&mut *self.errorHandler.write().unwrap(), handler);
        drop(old);
    }
    pub(crate) async fn invokeNotFound(
        &self,
        request: Arc<HttpRequest>,
        response: ResponseRef,
    ) -> Result<(), HttpError> {
        if self.adapter.isHeadersSent(&response) {
            return Ok(());
        }
        let mut fallbacks = self.notFoundFallbacks.read().unwrap().clone();
        fallbacks.extend(
            self.mountedFallbacks
                .read()
                .unwrap()
                .iter()
                .map(|(_, f)| f.clone()),
        );
        for fallback in fallbacks {
            crate::helpers::rethrow::invoke_callback(|| {
                fallback(request.clone(), response.clone())
            })
            .await
            .map_err(HttpError::Unknown)??;
            if self.adapter.isHeadersSent(&response) {
                return Ok(());
            }
        }
        let handler = self.notFoundHandler.read().unwrap().clone();
        if let Some(handler) = handler {
            crate::helpers::rethrow::invoke_callback(|| handler(request.clone(), response.clone()))
                .await
                .map_err(HttpError::Unknown)??;
            if self.adapter.isHeadersSent(&response) {
                return Ok(());
            }
        }
        let method = self.adapter.getRequestMethod(&request);
        let url = self.adapter.getRequestUrl(&request);
        Err(HttpError::Exception {
            status: 404,
            response: HttpValue::Object(BTreeMap::from([
                (
                    "message".into(),
                    HttpValue::String(format!("Cannot {method} {url}")),
                ),
                ("error".into(), HttpValue::String("Not Found".into())),
                ("statusCode".into(), HttpValue::Unsigned(404)),
            ])),
            errorCode: None,
        })
    }
    pub async fn registerNotFoundHandler(
        &self,
        request: Arc<HttpRequest>,
        response: ResponseRef,
    ) -> Result<(), String> {
        match self.invokeNotFound(request.clone(), response.clone()).await {
            Ok(()) => Ok(()),
            Err(error) => {
                self.registerExceptionHandler(error, request, response, None)
                    .await
            }
        }
    }
    pub async fn execute(
        &self,
        route: ResolvedRoute,
        request: Arc<HttpRequest>,
        response: ResponseRef,
        context: ContextId,
    ) -> Result<(), HttpError> {
        if self
            .executeWithContinuation(route, request, response, context)
            .await?
        {
            return Err(HttpError::Unknown(
                "route next requires application dispatch".into(),
            ));
        }
        Ok(())
    }
    pub(crate) async fn executeWithContinuation(
        &self,
        route: ResolvedRoute,
        request: Arc<HttpRequest>,
        response: ResponseRef,
        context: ContextId,
    ) -> Result<bool, HttpError> {
        // Match the upstream request-scoped callback boundary: initialize the
        // controller and its class enhancers before any guard/pipe/interceptor
        // can fail. Error selection observes only the successful instances.
        if let Some(module) = &route.controllerModule {
            request.extensions.insert(module.clone());
        } else {
            request.extensions.remove::<crate::ModuleRef>();
        }
        if let (Some(module), Some(wrapper)) = (&route.controllerModule, &route.instanceWrapper) {
            module
                .resolveController(&wrapper.token, &context)
                .await
                .map_err(HttpError::Unknown)?;
        }
        // APP_* bindings use a single root inquirer per native request. Resolve
        // scoped global filters on entry, not on the exception path.
        for binding in self
            .config
            .getScopedApplicationEnhancers(crate::constants::EnhancerSubtype::Filter)
        {
            binding
                .resolve(&context)
                .await
                .map_err(HttpError::Unknown)?;
        }
        let mut metadata = (*RouterExecutionContext::getMetadata(&route)).clone();
        RouterExecutionContext::bindEnhancers(&mut metadata, &context)
            .map_err(HttpError::Unknown)?;
        use crate::guards::guards_context_creator::GuardsContextCreator;
        use crate::interceptors::interceptors_context_creator::InterceptorsContextCreator;
        use crate::pipes::pipes_context_creator::PipesContextCreator;
        let mut guards = GuardsContextCreator
            .getGlobalMetadataInContext(&self.config, &context, true)
            .await
            .map_err(HttpError::Unknown)?;
        guards.append(&mut metadata.guards);
        metadata.guards = guards;
        let mut pipes = PipesContextCreator
            .getGlobalMetadataInContext(&self.config, &context, true)
            .await
            .map_err(HttpError::Unknown)?;
        pipes.append(&mut metadata.pipes);
        metadata.pipes = pipes;
        crate::helpers::context_utils::ContextUtils::warnOnMissingParamtypes(
            &metadata,
            route
                .instanceWrapper
                .as_ref()
                .map(|wrapper| wrapper.name.as_str())
                .unwrap_or("Controller"),
        );
        let mut interceptors = InterceptorsContextCreator
            .getGlobalMetadataInContext(&self.config, &context, true)
            .await
            .map_err(HttpError::Unknown)?;
        interceptors.append(&mut metadata.interceptors);
        metadata.interceptors = interceptors;
        RouterExecutionContext::new(self.adapter.clone())
            .withConfig(self.config.clone())
            .createWithContinuation(Arc::new(metadata), request, response, context)
            .await
    }
    pub async fn registerExceptionHandler(
        &self,
        error: HttpError,
        request: Arc<HttpRequest>,
        response: ResponseRef,
        route: Option<&ResolvedRoute>,
    ) -> Result<(), String> {
        self.registerExceptionHandlerInContext(error, request, response, route, None)
            .await
    }
    pub async fn registerExceptionHandlerInContext(
        &self,
        error: HttpError,
        request: Arc<HttpRequest>,
        response: ResponseRef,
        route: Option<&ResolvedRoute>,
        context: Option<&ContextId>,
    ) -> Result<(), String> {
        let mut error = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.adapter.mapException(error)
        }))
        .unwrap_or_else(|_| HttpError::Unknown("adapter exception mapping panicked".into()));
        let handler = self.errorHandler.read().unwrap().clone();
        if let Some(handler) = handler.filter(|_| !self.adapter.isHeadersSent(&response)) {
            match crate::helpers::rethrow::invoke_callback(|| {
                handler(error.clone(), request.clone(), response.clone())
            })
            .await
            {
                Ok(Ok(())) if self.adapter.isHeadersSent(&response) => return Ok(()),
                Ok(Ok(())) => {} // fall through to the original exception
                Ok(Err(failure)) => error = failure,
                Err(failure) => error = HttpError::Unknown(failure),
            }
        }
        use super::interfaces::exceptions_filter_interface::SelectedExceptionFilter;
        let mut filters: Vec<SelectedExceptionFilter> = route
            .map(|r| r.filters.iter().cloned().map(Into::into).collect())
            .unwrap_or_default();
        if let (Some(route), Some(context)) = (route, context) {
            use crate::helpers::context_utils::native_enhancers::Binding;
            // Preserve declared positions even for uninstantiated class filters.
            // Removing an absent filter before inserting the next shifts indices.
            let mut slots: Vec<Option<SelectedExceptionFilter>> =
                filters.into_iter().map(Some).collect();
            for binding in &route.handler.enhancerBindings {
                let (index, selected) = match binding {
                    Binding::Filter(index, bind) => (
                        *index,
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            Ok(Some(SelectedExceptionFilter::from(bind(context))))
                        })),
                    ),
                    Binding::SelectedFilter(index, bind) => (
                        *index,
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            Ok(Some(bind(context)))
                        })),
                    ),
                    Binding::InitializedFilter(index, bind) => (
                        *index,
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| bind(context))),
                    ),
                    _ => continue,
                };
                if index > slots.len() {
                    return self.baseExceptionFilter().catch(
                        &HttpError::Unknown("invalid class filter position".into()),
                        &response,
                    );
                }
                match selected {
                    Ok(Ok(filter)) => slots.insert(index, filter),
                    Ok(Err(failure)) => {
                        HttpError::Unknown(failure).logUnhandled(self.exceptionLogger.as_ref());
                        slots.insert(index, None);
                    }
                    Err(_) => {
                        HttpError::Unknown("class filter binding panicked".into())
                            .logUnhandled(self.exceptionLogger.as_ref());
                        slots.insert(index, None);
                    }
                }
            }
            filters = slots.into_iter().flatten().collect();
        }
        let registry = RouterExceptionFilters::new(&self.config, self.exceptionLogger.as_ref());
        let mut global = registry.getGlobalMetadata(route.and(context));
        global.append(&mut filters);
        RouterExceptionFilters
            .createSelected(self.adapter.clone(), &global, self.exceptionLogger.clone())
            .next(error, request, response)
            .await
    }
}

impl super::interfaces::resolver_interface::Resolver for RoutesResolver {
    fn resolve(
        &self,
        routes: Vec<ResolvedRoute>,
        options: super::interfaces::route_resolution_options_interface::RouteResolutionOptions,
    ) -> Result<(), String> {
        self.resolveWithOptions(routes, options)
    }
    fn registerResolvedRoute(&self, route: ResolvedRoute) -> Result<(), String> {
        RoutesResolver::registerResolvedRoute(self, route)
    }
    fn registerNotFoundHandler(
        &self,
        request: Arc<HttpRequest>,
        response: ResponseRef,
    ) -> super::interfaces::resolver_interface::ResolverFuture<'_> {
        Box::pin(RoutesResolver::registerNotFoundHandler(
            self, request, response,
        ))
    }
    fn registerExceptionHandler(
        &self,
        error: HttpError,
        request: Arc<HttpRequest>,
        response: ResponseRef,
    ) -> super::interfaces::resolver_interface::ResolverFuture<'_> {
        Box::pin(RoutesResolver::registerExceptionHandler(
            self, error, request, response, None,
        ))
    }
}
