use crate::injector::instance_wrapper::{Instance, InstanceWrapper};
pub use nest_common::contracts::application_options::*;
use std::sync::{Arc, OnceLock, RwLock};
#[derive(Clone)]
pub struct ScopedApplicationEnhancer {
    pub adapter: Option<crate::interfaces::module_definition_interface::EnhancerAdapter>,
    pub kind: crate::constants::EnhancerSubtype,
    pub providerKey: crate::injector::instance_wrapper::InjectionToken,
    pub module: crate::injector::module_ref::ModuleRef,
}
impl ScopedApplicationEnhancer {
    pub async fn resolve(
        &self,
        context: &crate::injector::instance_wrapper::ContextId,
    ) -> Result<Instance, String> {
        let instance = self.module
            .resolve(&self.providerKey, Some(context.clone()), Default::default())
            .await?
            .one()?;
        self.adapt(instance)
    }
    fn adapt(&self, instance: Instance) -> Result<Instance, String> {
        match self.adapter {
            Some(adapt) => adapt(instance),
            None => Ok(instance),
        }
    }
    pub(crate) fn getInitialized(
        &self,
        context: &crate::injector::instance_wrapper::ContextId,
    ) -> Result<Option<Instance>, String> {
        self.module
            .getInitializedProvider(&self.providerKey, context)?
            .map(|instance| self.adapt(instance))
            .transpose()
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedVersioningOptions {
    pub strategy: VersioningType,
    pub defaultVersion: Option<Vec<Option<String>>>,
}
impl IntoVersioningOptions for ResolvedVersioningOptions {
    fn into_versioning_options(self) -> VersioningSnapshot {
        (VersioningOptions { strategy: self.strategy, defaultVersion: vec![] }, self.defaultVersion)
    }
}
pub type VersioningSnapshot = (VersioningOptions, Option<Vec<Option<String>>>);

/// The default may be omitted, explicitly empty, or contain VERSION_NEUTRAL.
pub trait IntoVersioningOptions {
    fn into_versioning_options(self) -> VersioningSnapshot;
}
impl IntoVersioningOptions for VersioningOptions {
    fn into_versioning_options(self) -> VersioningSnapshot {
        let defaults = (!self.defaultVersion.is_empty())
            .then(|| self.defaultVersion.iter().cloned().map(Some).collect());
        (self, defaults)
    }
}
impl IntoVersioningOptions for VersioningSnapshot {
    fn into_versioning_options(self) -> VersioningSnapshot { self }
}
use crate::router::router_response_controller::ViewRenderer;
use std::path::{Path, PathBuf};

pub struct ViewDirectories(Vec<PathBuf>);
macro_rules! single_view_directory {
    ($($ty:ty),+) => {$(
        impl From<$ty> for ViewDirectories {
            fn from(path: $ty) -> Self { Self(vec![PathBuf::from(path)]) }
        }
    )+};
}
single_view_directory!(PathBuf, &Path, &PathBuf, String, &str, &String);
impl<P: Into<PathBuf>> From<Vec<P>> for ViewDirectories {
    fn from(paths: Vec<P>) -> Self { Self(paths.into_iter().map(Into::into).collect()) }
}
impl<P: Into<PathBuf>, const N: usize> From<[P; N]> for ViewDirectories {
    fn from(paths: [P; N]) -> Self { Self(paths.into_iter().map(Into::into).collect()) }
}
pub enum ViewEngine {
    Named(String),
    Renderer(ViewRenderer),
}
impl From<String> for ViewEngine {
    fn from(name: String) -> Self { Self::Named(name) }
}
impl From<&str> for ViewEngine {
    fn from(name: &str) -> Self { Self::Named(name.to_owned()) }
}
impl From<ViewRenderer> for ViewEngine {
    fn from(renderer: ViewRenderer) -> Self { Self::Renderer(renderer) }
}
impl<F, Fut> From<Arc<F>> for ViewEngine
where
    F: Fn(String, Instance) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<String, String>> + Send + 'static,
{
    fn from(renderer: Arc<F>) -> Self {
        Self::Renderer(Arc::new(move |name, model| Box::pin(renderer(name, model))))
    }
}

#[derive(Default)]
struct Views {
    locals: serde_json::Map<String, serde_json::Value>,
    engines: std::collections::HashMap<String, ViewRenderer>,
    selected: Option<ViewEngine>,
    directories: Arc<[PathBuf]>,
}

#[derive(Default)]
pub struct ApplicationConfig {
    pub(crate) httpServices: crate::adapters::http_services::HttpServices,
    pub(crate) tcpHandshake: OnceLock<crate::adapters::http_server::TcpHandshake>,
    scopedApplicationEnhancers: RwLock<Vec<ScopedApplicationEnhancer>>,
    globalPrefix: RwLock<(String, Arc<GlobalPrefixOptions>)>,
    ioAdapter: RwLock<Option<Instance>>,
    globalPipes: RwLock<Vec<Instance>>,
    globalFilters: RwLock<Vec<Instance>>,
    globalInterceptors: RwLock<Vec<Instance>>,
    globalGuards: RwLock<Vec<Instance>>,
    globalPreRequestHooks: RwLock<Vec<Instance>>,
    views: RwLock<Views>,
    // The native typed default is published with its strategy, so a neutral
    // version cannot be confused with missing configuration or an empty list.
    versioningOptions: RwLock<Option<VersioningSnapshot>>,
    routeConflictPolicy: RwLock<Option<RouteConflictPolicy>>,
    routeResolutionStrategy: RwLock<Option<RouteResolutionStrategy>>,
    cookieSigner: RwLock<Option<Arc<crate::helpers::cookies::cookie_signer::CookieSigner>>>,
    globalRequestPipes: RwLock<Vec<Arc<InstanceWrapper>>>,
    globalRequestFilters: RwLock<Vec<Arc<InstanceWrapper>>>,
    scopedFilterWarningEmitted: std::sync::atomic::AtomicBool,
    globalRequestInterceptors: RwLock<Vec<Arc<InstanceWrapper>>>,
    globalRequestGuards: RwLock<Vec<Arc<InstanceWrapper>>>,
}
impl ApplicationConfig {
    /// Set a platform-provided secure handshake before starting the native listener.
    pub fn setTcpHandshake(
        &self,
        handshake: crate::adapters::http_server::TcpHandshake,
    ) -> Result<(), String> {
        self.tcpHandshake
            .set(handshake)
            .map_err(|_| "TCP handshake has already been configured".into())
    }
    /// Mount a transport service at the HTTP wire boundary, for example a
    /// WebSocket upgrade or an Engine.IO polling endpoint.
    pub fn mountHttpService(
        &self,
        path: &str,
        service: crate::adapters::http_services::HttpService,
    ) -> Result<crate::adapters::http_services::HttpServiceMount, String> {
        self.httpServices.mount(path, service)
    }
    pub fn new(ioAdapter: Option<Instance>) -> Self {
        Self {
            ioAdapter: RwLock::new(ioAdapter),
            ..Self::default()
        }
    }
    pub fn setGlobalPrefix(&self, prefix: impl Into<String>) {
        self.globalPrefix.write().unwrap().0 = prefix.into();
    }
    pub fn getGlobalPrefix(&self) -> String {
        self.globalPrefix.read().unwrap().0.clone()
    }
    pub fn setGlobalPrefixOptions(&self, options: GlobalPrefixOptions) {
        self.globalPrefix.write().unwrap().1 = Arc::new(options);
    }
    pub fn getGlobalPrefixOptions(&self) -> GlobalPrefixOptions {
        self.global_prefix_options_snapshot().as_ref().clone()
    }
    pub(crate) fn global_prefix_options_snapshot(&self) -> Arc<GlobalPrefixOptions> {
        self.globalPrefix.read().unwrap().1.clone()
    }
    /// Set prefix and its exclusions in a single publication.
    pub fn set_global_prefix_config(
        &self,
        prefix: impl Into<String>,
        options: GlobalPrefixOptions,
    ) {
        *self.globalPrefix.write().unwrap() = (prefix.into(), Arc::new(options));
    }
    pub fn global_prefix_config(&self) -> (String, GlobalPrefixOptions) {
        let config = self.globalPrefix.read().unwrap();
        (config.0.clone(), config.1.as_ref().clone())
    }
    pub fn setIoAdapter(&self, adapter: Instance) {
        let previous = self.ioAdapter.write().unwrap().replace(adapter);
        drop(previous);
    }
    pub fn getIoAdapter(&self) -> Option<Instance> {
        self.ioAdapter.read().unwrap().clone()
    }
    pub fn setViewRenderer(
        &self,
        renderer: Option<crate::router::router_response_controller::ViewRenderer>,
    ) {
        let old = std::mem::replace(&mut self.views.write().unwrap().selected, renderer.map(ViewEngine::Renderer));
        drop(old);
    }
    pub fn registerViewEngine(&self, name: &str, renderer: ViewRenderer) -> Result<(), String> {
        let name = name.trim_start_matches('.');
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')) {
            return Err("invalid view engine extension".into());
        }
        let old = self.views.write().unwrap().engines.insert(name.to_owned(), renderer);
        drop(old);
        Ok(())
    }
    pub fn setViewEngine(&self, engine: ViewEngine) -> Result<(), String> {
        let mut views = self.views.write().unwrap();
        let selected = match engine {
            ViewEngine::Named(name) => {
                let name = name.trim_start_matches('.');
                if !views.engines.contains_key(name) {
                    return Err(format!("view engine '{name}' is not registered"));
                }
                ViewEngine::Named(name.to_owned())
            }
            other => other,
        };
        let old = views.selected.replace(selected);
        drop(views);
        drop(old);
        Ok(())
    }
    pub fn setBaseViewsDir(&self, directory: std::path::PathBuf) {
        self.setViewDirectories(directory.into());
    }
    pub fn setViewDirectories(&self, directories: ViewDirectories) {
        self.views.write().unwrap().directories = directories.0.into();
    }
    pub fn setLocal(&self, key: impl Into<String>, value: serde_json::Value) {
        self.views.write().unwrap().locals.insert(key.into(), value);
    }
    pub fn getViewRenderer(
        &self,
    ) -> Option<crate::router::router_response_controller::ViewRenderer> {
        let views = self.views.read().unwrap();
        let (render, extension) = match views.selected.as_ref()? {
            ViewEngine::Named(name) => (views.engines.get(name)?.clone(), Some(name.clone())),
            ViewEngine::Renderer(render) => (render.clone(), None),
        };
        let locals = views.locals.clone();
        let bases = views.directories.clone();
        drop(views);
        let render: ViewRenderer = if locals.is_empty() { render } else {
            Arc::new(move |name, data| {
                let mut model = locals.clone();
                let fields = if let Some(value) = data.downcast_ref::<serde_json::Value>() {
                    value.clone()
                } else if let Some(value) = data.downcast_ref::<nest_common::HttpValue>() {
                    match crate::helpers::json_value::to_json(value) {
                        Ok(value) => value,
                        Err(error) => return Box::pin(async move { Err(error) }),
                    }
                } else if data.is::<()>() { serde_json::Value::Null } else {
                    return Box::pin(async { Err("view locals require an object model".into()) });
                };
                match fields {
                    serde_json::Value::Object(fields) => model.extend(fields),
                    serde_json::Value::Null => (),
                    _ => return Box::pin(async { Err("view locals require an object model".into()) }),
                }
                render(name, Arc::new(serde_json::Value::Object(model)))
            })
        };
        if bases.is_empty() && extension.is_none() { return Some(render); }
        Some(Arc::new(move |name, data| {
            use std::path::Component;
            if Path::new(&name).components().any(|part| {
                !matches!(part, Component::Normal(_) | Component::CurDir)
            }) {
                return Box::pin(async { Err("invalid relative view name".to_owned()) });
            }
            let mut template = PathBuf::from(name);
            if let Some(ext) = &extension && template.extension().is_none() {
                template.set_extension(ext);
            }
            let bases = bases.clone();
            let render = render.clone();
            Box::pin(async move {
                let path = match bases.as_ref() {
                    [] => template,
                    [base] => base.join(template),
                    _ => {
                        // Preserve search precedence. A renderer failure is not
                        // a missing file and must never trigger a second render.
                        let mut selected = None;
                        for base in bases.iter() {
                            let path = base.join(&template);
                            let metadata = if tokio::runtime::Handle::try_current().is_ok() {
                                tokio::fs::metadata(&path).await
                            } else {
                                std::fs::metadata(&path)
                            };
                            match metadata {
                                Ok(info) if info.is_file() => { selected = Some(path); break; }
                                Ok(_) => continue,
                                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                                Err(e) => return Err(e.to_string()),
                            }
                        }
                        selected.ok_or_else(|| format!("view '{}' not found", template.display()))?
                    }
                };
                let path = path.into_os_string().into_string().map_err(|_| "view path is not UTF-8")?;
                render(path, data).await
            })
        }))
    }
    pub fn registerPreRequestHook(&self, hooks: Vec<Instance>) {
        self.globalPreRequestHooks.write().unwrap().extend(hooks);
    }
    pub fn getGlobalPreRequestHooks(&self) -> Vec<Instance> {
        self.globalPreRequestHooks.read().unwrap().clone()
    }
    pub fn enableVersioning(&self, options: impl IntoVersioningOptions) {
        let (options, defaults) = options.into_versioning_options();
        self.setVersioning(options, defaults);
    }
    /// Typed default versions: `None` within the list denotes VERSION_NEUTRAL.
    /// An empty list is an explicit empty version value; unlike the legacy API
    /// it does not mean that default metadata is absent.
    pub fn enableVersioningWithDefault(
        &self,
        options: VersioningOptions,
        defaults: Vec<Option<String>>,
    ) {
        self.enableVersioning((options, Some(defaults)));
    }
    fn setVersioning(
        &self,
        mut options: VersioningOptions,
        mut defaults: Option<Vec<Option<String>>>,
    ) {
        if let Some(defaults) = &mut defaults {
            let mut seen = std::collections::HashSet::new();
            defaults.retain(|version| seen.insert(version.clone()));
        }
        // Preserve the old public struct as the concrete-string projection.
        options.defaultVersion = defaults.iter().flatten().flatten().cloned().collect();
        let old = (*self.versioningOptions.write().unwrap()).replace((options, defaults));
        drop(old);
    }
    pub fn getVersioning(&self) -> Option<ResolvedVersioningOptions> {
        self.versioningOptions.read().unwrap().as_ref().map(|(options, defaults)| {
            ResolvedVersioningOptions {
                strategy: options.strategy.clone(),
                defaultVersion: defaults.clone(),
            }
        })
    }
    /// Concrete versions for route helpers that take defaults separately.
    pub fn getVersioningOptions(&self) -> Option<VersioningOptions> {
        self.versioningOptions
            .read()
            .unwrap()
            .as_ref()
            .map(|(options, _)| options.clone())
    }
    /// One coherent snapshot, retaining neutral and explicitly empty defaults.
    pub fn getVersioningWithDefault(
        &self,
    ) -> Option<(VersioningOptions, Option<Vec<Option<String>>>)> {
        self.versioningOptions.read().unwrap().clone()
    }
    pub fn setRouteConflictPolicy(&self, policy: Option<RouteConflictPolicy>) {
        *self.routeConflictPolicy.write().unwrap() = policy;
    }
    pub fn getRouteConflictPolicy(&self) -> Option<RouteConflictPolicy> {
        *self.routeConflictPolicy.read().unwrap()
    }
    pub fn setRouteResolutionStrategy(&self, strategy: Option<RouteResolutionStrategy>) {
        *self.routeResolutionStrategy.write().unwrap() = strategy;
    }
    pub fn getRouteResolutionStrategy(&self) -> Option<RouteResolutionStrategy> {
        *self.routeResolutionStrategy.read().unwrap()
    }
    pub fn setCookieSigner(
        &self,
        signer: Option<Arc<crate::helpers::cookies::cookie_signer::CookieSigner>>,
    ) {
        *self.cookieSigner.write().unwrap() = signer;
    }
    pub fn getCookieSigner(
        &self,
    ) -> Option<Arc<crate::helpers::cookies::cookie_signer::CookieSigner>> {
        self.cookieSigner.read().unwrap().clone()
    }

    pub fn addScopedApplicationEnhancers(&self, enhancers: Vec<ScopedApplicationEnhancer>) {
        self.scopedApplicationEnhancers
            .write()
            .unwrap()
            .extend(enhancers);
    }
    pub fn getScopedApplicationEnhancers(
        &self,
        kind: crate::constants::EnhancerSubtype,
    ) -> Vec<ScopedApplicationEnhancer> {
        self.scopedApplicationEnhancers
            .read()
            .unwrap()
            .iter()
            .filter(|e| e.kind == kind)
            .cloned()
            .collect()
    }
    pub fn addGlobalPipe(&self, value: Instance) {
        self.globalPipes.write().unwrap().push(value);
    }
    pub fn useGlobalPipes(
        &self,
        values: Vec<Instance>,
    ) -> Result<(), crate::errors::exceptions::InvalidEnhancerException> {
        for value in &values {
            crate::helpers::assert_enhancer::assertEnhancer(
                value,
                crate::helpers::assert_enhancer::EnhancerKind::Pipe,
                None,
            )?;
        }
        self.globalPipes.write().unwrap().extend(values);
        Ok(())
    }
    pub fn getGlobalPipes(&self) -> Vec<Instance> {
        self.globalPipes.read().unwrap().clone()
    }
    pub fn addGlobalRequestPipe(&self, value: Arc<InstanceWrapper>) {
        self.globalRequestPipes.write().unwrap().push(value);
    }
    pub fn getGlobalRequestPipes(&self) -> Vec<Arc<InstanceWrapper>> {
        self.globalRequestPipes.read().unwrap().clone()
    }

    pub fn addGlobalFilter(&self, value: Instance) {
        self.globalFilters.write().unwrap().push(value);
    }
    pub fn useGlobalFilters(
        &self,
        values: Vec<Instance>,
    ) -> Result<(), crate::errors::exceptions::InvalidEnhancerException> {
        self.use_global_filters_with_warning(values, |message| eprintln!("{message}"));
        Ok(())
    }
    /// Preserve the registry in declaration order, even for invalid entries.
    pub fn use_global_filters_with_warning(
        &self,
        values: Vec<Instance>,
        mut warn: impl FnMut(&str),
    ) {
        for value in &values {
            crate::helpers::assert_enhancer::warnOnInvalidFilter(value, None, &mut warn);
        }
        self.globalFilters.write().unwrap().extend(values);
    }
    pub fn getGlobalFilters(&self) -> Vec<Instance> {
        self.globalFilters.read().unwrap().clone()
    }
    pub fn addGlobalRequestFilter(&self, value: Arc<InstanceWrapper>) {
        self.globalRequestFilters.write().unwrap().push(value);
    }
    pub fn getGlobalRequestFilters(&self) -> Vec<Arc<InstanceWrapper>> {
        self.globalRequestFilters.read().unwrap().clone()
    }
    pub(crate) fn takeScopedFilterWarning(&self) -> bool {
        use std::sync::atomic::Ordering;
        let has_scoped_filters = !self.globalRequestFilters.read().unwrap().is_empty()
            || !self
                .getScopedApplicationEnhancers(crate::constants::EnhancerSubtype::Filter)
                .is_empty();
        has_scoped_filters
            && !self
                .scopedFilterWarningEmitted
                .swap(true, Ordering::Relaxed)
    }

    pub fn addGlobalInterceptor(&self, value: Instance) {
        self.globalInterceptors.write().unwrap().push(value);
    }
    pub fn useGlobalInterceptors(
        &self,
        values: Vec<Instance>,
    ) -> Result<(), crate::errors::exceptions::InvalidEnhancerException> {
        for value in &values {
            crate::helpers::assert_enhancer::assertEnhancer(
                value,
                crate::helpers::assert_enhancer::EnhancerKind::Interceptor,
                None,
            )?;
        }
        self.globalInterceptors.write().unwrap().extend(values);
        Ok(())
    }
    pub fn getGlobalInterceptors(&self) -> Vec<Instance> {
        self.globalInterceptors.read().unwrap().clone()
    }
    pub fn addGlobalRequestInterceptor(&self, value: Arc<InstanceWrapper>) {
        self.globalRequestInterceptors.write().unwrap().push(value);
    }
    pub fn getGlobalRequestInterceptors(&self) -> Vec<Arc<InstanceWrapper>> {
        self.globalRequestInterceptors.read().unwrap().clone()
    }

    pub fn addGlobalGuard(&self, value: Instance) {
        self.globalGuards.write().unwrap().push(value);
    }
    pub fn useGlobalGuards(
        &self,
        values: Vec<Instance>,
    ) -> Result<(), crate::errors::exceptions::InvalidEnhancerException> {
        for value in &values {
            crate::helpers::assert_enhancer::assertEnhancer(
                value,
                crate::helpers::assert_enhancer::EnhancerKind::Guard,
                None,
            )?;
        }
        self.globalGuards.write().unwrap().extend(values);
        Ok(())
    }
    pub fn getGlobalGuards(&self) -> Vec<Instance> {
        self.globalGuards.read().unwrap().clone()
    }
    pub fn addGlobalRequestGuard(&self, value: Arc<InstanceWrapper>) {
        self.globalRequestGuards.write().unwrap().push(value);
    }
    pub fn getGlobalRequestGuards(&self) -> Vec<Arc<InstanceWrapper>> {
        self.globalRequestGuards.read().unwrap().clone()
    }
}
