use super::{
    routes_mapper::RouteInfo,
    utils::{CompiledRoute, mapToExcludeRoute},
};
use crate::interfaces::module_definition_interface::NativeController;
use crate::{
    exceptions::base_exception_filter::HttpError,
    injector::{
        instance_wrapper::{ContextId, InjectionToken},
        module_ref::ModuleRef,
    },
};
pub use nest_common::contracts::middleware::*;
use nest_common::contracts::route_info::IntoRoutes;
use std::{any::TypeId, collections::HashMap, sync::Arc};

/// Typed counterpart of passing a controller class to forRoutes or exclude.
pub struct ControllerRoutes<T>(std::marker::PhantomData<fn() -> T>);
pub fn controller<T: NativeController>() -> ControllerRoutes<T> {
    ControllerRoutes(std::marker::PhantomData)
}
/// Compose differently typed controller, path and RouteInfo arguments in order.
pub struct RouteTargets<A, B>(pub A, pub B);
impl<A: MiddlewareTarget, B: MiddlewareTarget> MiddlewareTarget for RouteTargets<A, B> {
    fn routes(self, builder: &MiddlewareBuilder) -> Result<Vec<RouteInfo>, String> {
        let mut result = self.0.routes(builder)?;
        result.extend(self.1.routes(builder)?);
        Ok(result)
    }
}
pub trait MiddlewareTarget: Sized {
    fn and<T: MiddlewareTarget>(self, other: T) -> RouteTargets<Self, T> {
        RouteTargets(self, other)
    }
    fn routes(self, builder: &MiddlewareBuilder) -> Result<Vec<RouteInfo>, String>;
}
impl<T: IntoRoutes> MiddlewareTarget for T {
    fn routes(self, _: &MiddlewareBuilder) -> Result<Vec<RouteInfo>, String> {
        self.into_routes()
            .iter()
            .map(|r| super::routes_mapper::RoutesMapper.tryMapRoute(r))
            .collect()
    }
}
impl<T: NativeController> MiddlewareTarget for ControllerRoutes<T> {
    fn routes(self, builder: &MiddlewareBuilder) -> Result<Vec<RouteInfo>, String> {
        builder.routesOf::<T>()
    }
}

/// Bind a class lazily to the actual request context, without creating a second DI container.
pub type MiddlewareFactory = Arc<dyn Fn(&ContextId) -> Middleware + Send + Sync>;
#[derive(Clone)]
pub enum MiddlewareEntry {
    Callback(Middleware),
    Class(MiddlewareFactory),
    Provider {
        wrapper: Option<Arc<crate::injector::instance_wrapper::InstanceWrapper>>,
        module: ModuleRef,
        token: InjectionToken,
        factory: MiddlewareFactory,
    },
    Bound {
        name: String,
        metadata: Arc<[nest_common::NativeMetadataEntry]>,
        inner: Arc<MiddlewareEntry>,
    },
}
impl MiddlewareEntry {
    /// Attach metadata before erasing a native callback's concrete type.
    pub fn withMetadata(self, source: &[nest_common::NativeMetadataEntry]) -> Self {
        let mut metadata = super::utils::copyMetadata(source);
        match self {
            Self::Bound {
                name,
                metadata: existing,
                inner,
            } => {
                let mut retained = existing.to_vec();
                retained.retain(|old| {
                    !metadata
                        .iter()
                        .any(|new| old.method == new.method && old.key == new.key)
                });
                retained.append(&mut metadata);
                Self::Bound {
                    name,
                    metadata: retained.into(),
                    inner,
                }
            }
            other => Self::Bound {
                name: super::utils::assignToken(None),
                metadata: metadata.into(),
                inner: Arc::new(other),
            },
        }
    }
    pub fn unbound(&self) -> &Self {
        let mut current = self;
        while let Self::Bound { inner, .. } = current {
            current = inner;
        }
        current
    }
    fn attachFilters(
        &mut self,
        handler: Arc<crate::exceptions::exceptions_handler::ExceptionsHandler>,
    ) {
        use super::middleware_module::MiddlewareModule;
        match self {
            Self::Bound { inner, .. } => Arc::make_mut(inner).attachFilters(handler),
            Self::Callback(callback) => {
                *callback = MiddlewareModule::createProxy(callback.clone(), handler)
            }
            Self::Class(factory) | Self::Provider { factory, .. } => {
                let inner = factory.clone();
                *factory = Arc::new(move |context| {
                    MiddlewareModule::createProxy(inner(context), handler.clone())
                });
            }
        }
    }
    pub fn isMiddlewareClass(&self) -> bool {
        matches!(self.unbound(), Self::Class(_) | Self::Provider { .. })
    }
    fn sameClass(&self, other: &Self) -> bool {
        match (self.unbound(), other.unbound()) {
            (
                Self::Provider {
                    module: a,
                    token: x,
                    ..
                },
                Self::Provider {
                    module: b,
                    token: y,
                    ..
                },
            ) => a.sameModule(b) && x == y,
            (Self::Class(a), Self::Class(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
    pub fn di<T: NestMiddleware>(module: ModuleRef) -> Self {
        Self::diToken::<T>(module, InjectionToken::of::<T>())
    }
    pub fn diToken<T: NestMiddleware>(module: ModuleRef, token: InjectionToken) -> Self {
        let metadata = module.middlewareMetadata(&token);
        Self::provider::<T>(module, token, None, metadata)
    }
    fn provider<T: NestMiddleware>(
        module: ModuleRef,
        token: InjectionToken,
        wrapper: Option<Arc<crate::injector::instance_wrapper::InstanceWrapper>>,
        (classes, metadata): (Vec<String>, Vec<nest_common::NativeMetadataEntry>),
    ) -> Self {
        if let Some(container) = module.middlewareContainer() {
            super::middleware_module::MiddlewareModule::warnAboutFilterClasses::<T>(
                &container, classes,
            );
        }
        let inner = Self::Provider {
            wrapper: wrapper.clone(),
            module: module.clone(),
            token: token.clone(),
            factory: Arc::new(move |context| {
                let (module, token, context) = (module.clone(), token.clone(), context.clone());
                let wrapper = wrapper.clone();
                Arc::new(move |request, response, next| {
                    let wrapper = wrapper.clone();
                    let (module, token, context) = (module.clone(), token.clone(), context.clone());
                    Box::pin(async move {
                        let instance = match wrapper {
                            Some(wrapper) => module
                                .resolveMiddleware(&wrapper, &context)
                                .await
                                .map_err(HttpError::Unknown)?,
                            None => module
                                .resolve(&token, Some(context), Default::default())
                                .await
                                .map_err(HttpError::Unknown)?
                                .one()
                                .map_err(HttpError::Unknown)?,
                        };
                        let instance = instance.downcast::<T>().map_err(|_| {
                            HttpError::Unknown("middleware provider type mismatch".into())
                        })?;
                        instance.r#use(request, response, next).await
                    })
                })
            }),
        };
        Self::Bound {
            name: super::utils::assignToken(Some(std::any::type_name::<T>())),
            metadata: metadata.into(),
            inner: Arc::new(inner),
        }
    }
}
impl From<Middleware> for MiddlewareEntry {
    fn from(value: Middleware) -> Self {
        Self::Bound {
            name: super::utils::assignToken(None),
            metadata: Arc::from([]),
            inner: Arc::new(Self::Callback(value)),
        }
    }
}
#[derive(Clone)]
pub struct MiddlewareConfiguration {
    // Clones returned by build() represent the same registration in Nest's Set.
    identity: Arc<()>,
    pub middleware: Vec<MiddlewareEntry>,
    pub forRoutes: Vec<CompiledRoute>,
    pub exclude: Vec<CompiledRoute>,
}
impl MiddlewareConfiguration {
    pub fn new(
        middleware: Vec<MiddlewareEntry>,
        forRoutes: Vec<CompiledRoute>,
        exclude: Vec<CompiledRoute>,
    ) -> Self {
        Self {
            identity: Arc::new(()),
            middleware,
            forRoutes,
            exclude,
        }
    }
    pub(super) fn identity(&self) -> *const () {
        Arc::as_ptr(&self.identity)
    }
}
/// Tuples and arrays let apply accept callbacks and typed DI entries together.
pub trait MiddlewareInput {
    fn append_to(self, out: &mut Vec<MiddlewareEntry>);
}
impl MiddlewareInput for MiddlewareEntry {
    fn append_to(self, out: &mut Vec<MiddlewareEntry>) {
        out.push(self)
    }
}
impl MiddlewareInput for Middleware {
    fn append_to(self, out: &mut Vec<MiddlewareEntry>) {
        out.push(self.into())
    }
}
impl MiddlewareInput for Vec<Middleware> {
    fn append_to(self, out: &mut Vec<MiddlewareEntry>) {
        out.extend(self.into_iter().map(MiddlewareEntry::from))
    }
}
impl<T: MiddlewareInput, const N: usize> MiddlewareInput for [T; N] {
    fn append_to(self, out: &mut Vec<MiddlewareEntry>) {
        for entry in self {
            entry.append_to(out)
        }
    }
}
impl<A: MiddlewareInput, B: MiddlewareInput> MiddlewareInput for (A, B) {
    fn append_to(self, out: &mut Vec<MiddlewareEntry>) {
        self.0.append_to(out);
        self.1.append_to(out)
    }
}
impl<A: MiddlewareInput, B: MiddlewareInput, C: MiddlewareInput> MiddlewareInput for (A, B, C) {
    fn append_to(self, out: &mut Vec<MiddlewareEntry>) {
        self.0.append_to(out);
        self.1.append_to(out);
        self.2.append_to(out)
    }
}
/// A module's synchronous configure hook uses its existing DI-created instance.
pub trait NestModule: Send + Sync + 'static {
    fn configure(&self, consumer: &mut MiddlewareBuilder, module: ModuleRef) -> Result<(), String>;
}
/// An async configure hook may await I/O without blocking other modules.
pub trait AsyncNestModule: Send + Sync + 'static {
    fn configure(
        &self,
        consumer: &mut MiddlewareBuilder,
        module: ModuleRef,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
}
pub type AsyncMiddlewareConfigurer =
    for<'a> fn(
        crate::injector::instance_wrapper::Instance,
        &'a mut MiddlewareBuilder,
        ModuleRef,
    ) -> futures_util::future::BoxFuture<'a, Result<(), String>>;
pub type MiddlewareConfigurer = fn(
    crate::injector::instance_wrapper::Instance,
    &mut MiddlewareBuilder,
    ModuleRef,
) -> Result<(), String>;
#[derive(Default)]
pub struct MiddlewareBuilder {
    pub(super) module: Option<ModuleRef>,
    classes: HashMap<InjectionToken, MiddlewareEntry>,
    httpAdapter: Option<Arc<dyn crate::adapters::AbstractHttpAdapter>>,
    servedRoutes: Arc<[RouteInfo]>,
    controllers: Arc<HashMap<TypeId, Vec<RouteInfo>>>,
    middlewareCollection: Vec<MiddlewareConfiguration>,
    pathExtractor: Option<super::route_info_path_extractor::RouteInfoPathExtractor>,
    caseInsensitive: bool,
}
type ClassFactory = fn(&mut MiddlewareBuilder, bool) -> Result<MiddlewareEntry, String>;
pub struct ConfigProxy<'a> {
    filters: Vec<crate::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata>,
    class: Option<ClassFactory>,
    builder: &'a mut MiddlewareBuilder,
    middleware: Vec<MiddlewareEntry>,
    excludedRoutes: Vec<RouteInfo>,
    error: Option<String>,
}
impl MiddlewareBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    /// Translate logical route paths to global-prefix/URI-version paths.
    /// Default builder still accepts already-served paths for compatibility.
    pub fn forApplication(config: Arc<crate::application_config::ApplicationConfig>) -> Self {
        Self {
            pathExtractor: Some(
                super::route_info_path_extractor::RouteInfoPathExtractor::new(config),
            ),
            ..Self::default()
        }
    }
    pub fn forApplicationWithRoutes(
        config: Arc<crate::application_config::ApplicationConfig>,
        routes: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
    ) -> Self {
        Self {
            controllers: super::routes_mapper::RoutesMapper
                .indexControllers(routes, config.getVersioning().is_some())
                .into(),
            servedRoutes: super::routes_mapper::RoutesMapper
                .mapControllersToRouteInfo(routes)
                .into_iter()
                .map(|mut route| {
                    route.path = toServedPath(&route.path);
                    route
                })
                .collect(),
            pathExtractor: Some(
                super::route_info_path_extractor::RouteInfoPathExtractor::new(config)
                    .withControllerRoutes(routes),
            ),
            ..Self::default()
        }
    }
    pub(super) fn withDeclaredControllers(
        mut self,
        container: &crate::injector::container::NestContainer,
    ) -> Self {
        super::routes_mapper::RoutesMapper::new(container, container.applicationConfig())
            .includeDeclarations(Arc::make_mut(&mut self.controllers));
        self
    }
    /// Share only the application route snapshot, never the module's mutable registrations.
    pub(super) fn forModule(&self) -> Self {
        Self {
            httpAdapter: self.httpAdapter.clone(),
            servedRoutes: self.servedRoutes.clone(),
            controllers: self.controllers.clone(),
            middlewareCollection: Vec::new(),
            module: None,
            classes: HashMap::new(),
            pathExtractor: self.pathExtractor.clone(),
            caseInsensitive: self.caseInsensitive,
        }
    }
    pub fn withHttpAdapter(
        mut self,
        adapter: Option<Arc<dyn crate::adapters::AbstractHttpAdapter>>,
    ) -> Self {
        self.httpAdapter = adapter;
        self
    }
    pub fn getHttpAdapter(&self) -> Option<Arc<dyn crate::adapters::AbstractHttpAdapter>> {
        self.httpAdapter.clone()
    }
    pub fn getGlobalPrefix(&self) -> String {
        self.pathExtractor
            .as_ref()
            .map(|p| p.globalPrefix())
            .unwrap_or_default()
    }
    /// Static assets use a literal mount independent of API versioning.
    pub fn applyStaticAssets(&mut self, middleware: Middleware) -> Result<(), String> {
        let all = CompiledRoute::new(RouteInfo::new("*", None))?;
        self.middlewareCollection.push(MiddlewareConfiguration::new(
            vec![MiddlewareEntry::from(middleware)],
            vec![all],
            vec![],
        ));
        Ok(())
    }
    pub fn routesOf<T: NativeController>(&self) -> Result<Vec<RouteInfo>, String> {
        self.controllers
            .get(&TypeId::of::<T>())
            .cloned()
            .ok_or_else(|| {
                format!(
                    "No controller routes registered for {} in this application",
                    std::any::type_name::<T>()
                )
            })
    }
    pub fn getServedRoutes(&self) -> &[RouteInfo] {
        &self.servedRoutes
    }
    pub fn withCaseSensitivity(mut self, caseSensitive: bool) -> Self {
        self.caseInsensitive = !caseSensitive;
        self.pathExtractor = self
            .pathExtractor
            .take()
            .map(|e| e.withCaseSensitivity(caseSensitive));
        self
    }
    pub fn apply(&mut self, middleware: impl MiddlewareInput) -> ConfigProxy<'_> {
        let mut entries = Vec::new();
        middleware.append_to(&mut entries);
        self.applyEntries(entries)
    }
    /// Inject a middleware class in the declaring module without also listing
    /// it as a provider. Reuse its wrapper across the module's configurations.
    pub fn applyClass<
        T: NestMiddleware + crate::interfaces::module_definition_interface::NativeInjectable,
    >(
        &mut self,
    ) -> Result<ConfigProxy<'_>, String> {
        if self.module.is_none() {
            return Err("applyClass requires a module configuration context".into());
        }
        let mut proxy = self.applyEntries(Vec::new());
        proxy.class = Some(Self::bindClass::<T>);
        Ok(proxy)
    }
    fn bindClass<
        T: NestMiddleware + crate::interfaces::module_definition_interface::NativeInjectable,
    >(
        &mut self,
        wrapped: bool,
    ) -> Result<MiddlewareEntry, String> {
        let module = self.module.clone().ok_or("missing middleware module")?;
        let mut token = InjectionToken::of::<T>();
        if !wrapped && let Some(entry) = self.classes.get(&token) {
            return Ok(entry.clone());
        }
        let provider = T::provider();
        let wrapper = module.middlewareWrapper(&provider)?;
        let metadata = ModuleRef::middlewareProviderMetadata(&provider);
        // Nest creates a distinct subclass for each exclusion list.
        if wrapped {
            token = InjectionToken::named(wrapper.id());
        }
        let entry = MiddlewareEntry::provider::<T>(module, token.clone(), Some(wrapper), metadata);
        if !wrapped {
            self.classes.insert(token, entry.clone());
        }
        Ok(entry)
    }
    pub fn applyDi<T: NestMiddleware>(&mut self, module: ModuleRef) -> ConfigProxy<'_> {
        self.applyEntries(vec![MiddlewareEntry::di::<T>(module)])
    }
    pub fn applyEntries(&mut self, middleware: Vec<MiddlewareEntry>) -> ConfigProxy<'_> {
        ConfigProxy {
            filters: Vec::new(),
            class: None,
            builder: self,
            middleware,
            excludedRoutes: vec![],
            error: None,
        }
    }
    pub fn build(&self) -> Vec<MiddlewareConfiguration> {
        self.middlewareCollection.clone()
    }
}
fn toServedPath(path: &str) -> String {
    // These are router paths, not mount expressions. A final dollar is literal.
    let path = path.trim_end_matches('/');
    if path.is_empty() {
        "/".into()
    } else {
        path.into()
    }
}
impl<'a> ConfigProxy<'a> {
    /// Middleware accepts filter instances. Class references are diagnostic only.
    pub fn useFilters(
        mut self,
        filters: impl IntoIterator<
            Item = crate::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata,
        >,
    ) -> Self {
        self.filters.extend(filters);
        self
    }
    pub fn exclude(mut self, routes: impl MiddlewareTarget) -> Self {
        if self.error.is_some() {
            return self;
        }
        match routes.routes(self.builder) {
            Err(error) => self.error = Some(error),
            Ok(routes) => match &self.builder.pathExtractor {
                Some(extractor) => self.excludedRoutes.extend(
                    routes
                        .iter()
                        .flat_map(|r| extractor.extractExclusionsFrom(r)),
                ),
                None => self.excludedRoutes.extend(routes),
            },
        }
        self
    }
    pub fn getExcludedRoutes(&self) -> &[RouteInfo] {
        &self.excludedRoutes
    }
    pub fn forRoutes(
        self,
        routes: impl MiddlewareTarget,
    ) -> Result<&'a mut MiddlewareBuilder, String> {
        if let Some(error) = self.error {
            return Err(error);
        }
        let forRoutes = self.compileMountPaths(routes.routes(self.builder)?)?;
        let raw = self
            .builder
            .getHttpAdapter()
            .is_some_and(|a| a.matchesRawMiddlewareTarget());
        let exclude: Vec<_> = mapToExcludeRoute(self.excludedRoutes)?
            .into_iter()
            .map(|mut r| {
                r.rawTarget = raw;
                r.withCaseSensitivity(!self.builder.caseInsensitive)
            })
            .collect();
        // Nest reuses class identity only when there is no exclusion wrapper.
        // Every function callback and every wrapped class gets its own identity.
        let mut middleware = Vec::with_capacity(self.middleware.len());
        if let Some(bind) = self.class {
            middleware.push(bind(self.builder, !exclude.is_empty())?);
        }
        for entry in self.middleware {
            if exclude.is_empty()
                && entry.isMiddlewareClass()
                && middleware.iter().any(|other| entry.sameClass(other))
            {
                continue;
            }
            middleware.push(entry);
        }
        if !self.filters.is_empty() {
            let adapter = self
                .builder
                .getHttpAdapter()
                .ok_or("middleware filters require an HTTP adapter")?;
            let handler = Arc::new(
                crate::router::router_exception_filters::RouterExceptionFilters.create(
                    adapter,
                    &[],
                    &[],
                    &self.filters,
                ),
            );
            for entry in &mut middleware {
                entry.attachFilters(handler.clone());
            }
        }
        self.builder
            .middlewareCollection
            .push(MiddlewareConfiguration::new(middleware, forRoutes, exclude));
        Ok(self.builder)
    }
    fn addCoveredExcludedRoutes(&self, mut routes: Vec<RouteInfo>) -> Vec<RouteInfo> {
        let Some(extractor) = &self.builder.pathExtractor else {
            return routes;
        };
        let original = routes.len();
        for i in 0..original {
            let target = &routes[i];
            let extra = extractor
                .extractExcludedRoutesCoveredBy(target)
                .into_iter()
                .chain(extractor.extractControllerRoutesCoveredBy(target));
            for item in extra {
                if !routes.contains(&item) {
                    routes.push(item);
                }
            }
        }
        routes
    }
    fn compileMountPaths(&self, routes: Vec<RouteInfo>) -> Result<Vec<CompiledRoute>, String> {
        use super::utils::isStaticPath;
        use crate::router::utils::isRequestMethodAll;
        // Compare all served paths together before discarding a static target.
        // A bare string also matches descendants, unlike an explicit ALL.
        let mut groups = Vec::new();
        for route in self.addCoveredExcludedRoutes(routes) {
            let mut mounts = match &self.builder.pathExtractor {
                Some(extractor) => extractor.mountSingle(&route),
                None => vec![route.clone()],
            };
            mounts.sort_by_key(|mount| mount.path != "/");
            let logical = Arc::new(route);
            let mut compiled = Vec::new();
            for mount in mounts {
                let mut entry = CompiledRoute::new(mount)?;
                entry.logical = Some(logical.clone());
                compiled.push(entry);
            }
            groups.push((logical, compiled));
        }
        let dynamic: Vec<_> = groups
            .iter()
            .filter(|(route, _)| route.path.contains([':', '*']))
            .collect();
        let mut retained = Vec::new();
        for (route, mounts) in &groups {
            if mounts.iter().all(|m| isStaticPath(&m.info.path))
                && dynamic.iter().any(|(other, patterns)| {
                    (route.method == other.method
                        || (isRequestMethodAll(other.method.as_deref())
                            && route.method.as_deref().is_some_and(|m| m != "-1")))
                        && mounts.iter().all(|m| {
                            patterns.iter().any(|pattern| {
                                pattern.coversStaticMount(&toServedPath(&m.info.path))
                            })
                        })
                })
            {
                retained.push(false);
            } else {
                retained.push(true);
            }
        }
        Ok(groups
            .into_iter()
            .zip(retained)
            .filter(|(_, keep)| *keep)
            .flat_map(|((_, mounts), _)| mounts)
            .map(|mount| mount.withCaseSensitivity(!self.builder.caseInsensitive))
            .collect())
    }
}
