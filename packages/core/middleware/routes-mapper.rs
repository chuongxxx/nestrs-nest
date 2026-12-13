use crate::router::interfaces::resolved_route_interface::ResolvedRoute;
pub use nest_common::contracts::route_info::RouteInfo;
use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    sync::Arc,
};
pub struct RoutesMapper;
pub struct ApplicationRoutesMapper<'a> {
    container: &'a crate::injector::container::NestContainer,
    config: Arc<crate::application_config::ApplicationConfig>,
}
impl RoutesMapper {
    pub fn new(
        container: &crate::injector::container::NestContainer,
        config: Arc<crate::application_config::ApplicationConfig>,
    ) -> ApplicationRoutesMapper<'_> {
        ApplicationRoutesMapper { container, config }
    }
}
impl ApplicationRoutesMapper<'_> {
    pub fn getRoutePath<T: crate::interfaces::module_definition_interface::NativeController>(
        &self,
    ) -> Result<Option<Vec<String>>, String> {
        RoutesMapper.getRoutePath::<T>(self.container)
    }
    pub fn getModulePath(
        &self,
        module: &crate::injector::module::Module,
    ) -> Result<Vec<String>, String> {
        RoutesMapper.getModulePath(self.container, module)
    }
    pub fn getHostModulesOfController<
        T: crate::interfaces::module_definition_interface::NativeController,
    >(
        &self,
    ) -> Result<Vec<Arc<crate::injector::module::Module>>, String> {
        RoutesMapper.getHostModulesOfController::<T>(self.container)
    }
    pub fn indexControllers(&self, routes: &[ResolvedRoute]) -> HashMap<TypeId, Vec<RouteInfo>> {
        let mut map = RoutesMapper.indexControllers(routes, self.config.getVersioning().is_some());
        self.includeDeclarations(&mut map);
        map
    }
    pub(super) fn includeDeclarations(&self, map: &mut HashMap<TypeId, Vec<RouteInfo>>) {
        for (key, _) in self.container.getModules().entries() {
            if let Some(metadata) = self.container.metadata(&key) {
                for c in &metadata.controllers {
                    if let crate::injector::instance_wrapper::InjectionToken::Type(id) =
                        &c.registration.token
                    {
                        map.entry(*id).or_default();
                    }
                }
            }
        }
    }
}
impl RoutesMapper {
    /// Explicit route registration is already at its served path, including URI version.
    pub fn mapRouteToRouteInfo(&self, route: &ResolvedRoute) -> RouteInfo {
        self.getRouteInfoFromObject(&RouteInfo {
            path: route.path.clone(),
            method: Some(route.method.clone()),
            version: route.version.clone(),
        })
    }
    pub fn mapControllersToRouteInfo(&self, routes: &[ResolvedRoute]) -> Vec<RouteInfo> {
        let mut seen = HashSet::new();
        // Nest visits each controller once, then all its declaring modules.
        let mut groups = indexmap::IndexMap::new();
        for route in routes {
            let id = Self::controllerId(route);
            let key = (id, &route.path, &route.method, &route.version);
            if seen.insert(key) {
                groups
                    .entry(id)
                    .or_insert_with(Vec::new)
                    .extend(Self::expandVersions(
                        &route.path,
                        &route.method,
                        route.version.as_deref(),
                    ));
            }
        }
        groups.into_values().flatten().collect()
    }
    fn controllerId(route: &ResolvedRoute) -> Option<TypeId> {
        route
            .handler
            .controller
            .or_else(|| match &route.instanceWrapper.as_ref()?.token {
                crate::injector::instance_wrapper::InjectionToken::Type(id) => Some(*id),
                _ => None,
            })
    }
    /// Validate user-supplied targets before publishing the configuration.
    pub fn isRouteInfo(&self, route: &RouteInfo) -> bool {
        matches!(
            route.method.as_deref(),
            None | Some(
                "-1" | "GET"
                    | "POST"
                    | "PUT"
                    | "DELETE"
                    | "PATCH"
                    | "ALL"
                    | "OPTIONS"
                    | "HEAD"
                    | "SEARCH"
                    | "PROPFIND"
                    | "PROPPATCH"
                    | "MKCOL"
                    | "COPY"
                    | "MOVE"
                    | "LOCK"
                    | "UNLOCK"
                    | "QUERY"
            )
        )
    }
    pub fn tryMapRoute(&self, route: &RouteInfo) -> Result<RouteInfo, String> {
        if !self.isRouteInfo(route) {
            return Err(format!(
                "Invalid middleware request method {:?} for {}",
                route.method, route.path
            ));
        }
        let mut info = self.getRouteInfoFromObject(route);
        if info.method.as_deref() == Some("-1") {
            info.method = None;
        }
        Ok(info)
    }
    /// Read only the current application's module graph. Controller classes
    /// without endpoints are valid targets and produce an empty route list.
    pub fn getHostModulesOfController<
        T: crate::interfaces::module_definition_interface::NativeController,
    >(
        &self,
        container: &crate::injector::container::NestContainer,
    ) -> Result<Vec<Arc<crate::injector::module::Module>>, String> {
        let _graph = container.tryGraphRead()?;
        let token = crate::injector::instance_wrapper::InjectionToken::of::<T>();
        Ok(container
            .getModules()
            .entries()
            .into_iter()
            .filter_map(|(key, module)| {
                container
                    .metadata(&key)?
                    .controllers
                    .iter()
                    .any(|c| c.registration.token == token)
                    .then_some(module)
            })
            .collect())
    }
    pub fn getModulePath(
        &self,
        container: &crate::injector::container::NestContainer,
        module: &crate::injector::module::Module,
    ) -> Result<Vec<String>, String> {
        let _graph = container.tryGraphRead()?;
        let mounts = crate::router::router_module::RouterModule::from_container(container)?;
        Ok(mounts
            .getModulePath(module.metatype())
            .map(|p| vec![p.to_owned()])
            .or_else(|| {
                container
                    .metadata(&module.token())
                    .map(|m| m.modulePath.clone())
            })
            .unwrap_or_default())
    }
    pub fn getRoutePath<T: crate::interfaces::module_definition_interface::NativeController>(
        &self,
        container: &crate::injector::container::NestContainer,
    ) -> Result<Option<Vec<String>>, String> {
        let _graph = container.tryGraphRead()?;
        let token = crate::injector::instance_wrapper::InjectionToken::of::<T>();
        for module in self.getHostModulesOfController::<T>(container)? {
            if let Some(metadata) = container.metadata(&module.token()) {
                if let Some(descriptor) = metadata
                    .controllers
                    .iter()
                    .find(|c| c.registration.token == token)
                    .and_then(|c| c.controller.as_ref())
                {
                    return Ok(Some(descriptor.paths.clone()));
                }
            }
        }
        Ok(None)
    }
    /// Use the router's application-local mount table. A controller can occur
    /// in multiple modules or host variants. Never apply the URI prefix twice.
    pub(crate) fn indexControllers(
        &self,
        routes: &[ResolvedRoute],
        versioning: bool,
    ) -> HashMap<TypeId, Vec<RouteInfo>> {
        let mut by_controller = HashMap::<TypeId, Vec<RouteInfo>>::new();
        for route in routes {
            let Some(id) = Self::controllerId(route) else {
                continue;
            };
            let Some(path) = &route.rawPath else { continue };
            let target = by_controller.entry(id).or_default();
            for info in Self::expandVersions(
                path,
                &route.method,
                versioning.then_some(route.version.as_deref()).flatten(),
            ) {
                if !target.contains(&info) {
                    target.push(info);
                }
            }
        }
        by_controller
    }

    fn expandVersions(
        path: &str,
        method: &str,
        versions: Option<&[Option<String>]>,
    ) -> Vec<RouteInfo> {
        let route = RouteInfo::new(path, Some(method));
        match versions {
            None => vec![route],
            Some(values) => values
                .iter()
                .map(|v| route.clone().withVersion(vec![v.clone()]))
                .collect(),
        }
    }
    pub fn getRouteInfoFromPath(&self, path: &str) -> RouteInfo {
        // None retains the native bare-path subtree matching API.
        RouteInfo::new(Self::addLeadingSlash(path), None)
    }
    pub fn getRouteInfoFromObject(&self, route: &RouteInfo) -> RouteInfo {
        RouteInfo {
            path: Self::addLeadingSlash(&route.path),
            ..route.clone()
        }
    }
    fn normalizeGlobalPath(path: &str) -> String {
        if path == "/" {
            String::new()
        } else {
            Self::addLeadingSlash(path)
        }
    }
    fn addLeadingSlash(path: &str) -> String {
        if path.is_empty() || path.starts_with('/') || path.starts_with("{/") {
            path.to_owned()
        } else {
            format!("/{path}")
        }
    }
    /// The Rust descriptor replaces prototype reflection; caller supplies every host module path.
    pub fn getRouteInfoFromController(
        &self,
        methods: &[crate::router::paths_explorer::RouteDefinition],
        controllerPaths: &[String],
        modulePaths: &[String],
        controllerVersion: Option<Vec<Option<String>>>,
        versioning: Option<&crate::application_config::VersioningOptions>,
    ) -> Vec<RouteInfo> {
        let default = versioning
            .filter(|v| !v.defaultVersion.is_empty())
            .map(|v| {
                v.defaultVersion
                    .iter()
                    .cloned()
                    .map(Some)
                    .collect::<Vec<_>>()
            });
        self.getRouteInfoFromControllerWithDefault(
            methods,
            controllerPaths,
            modulePaths,
            controllerVersion,
            versioning.is_some(),
            default,
        )
    }
    /// Typed counterpart for configurations with VERSION_NEUTRAL defaults.
    pub fn getRouteInfoFromControllerWithDefault(
        &self,
        methods: &[crate::router::paths_explorer::RouteDefinition],
        controllerPaths: &[String],
        modulePaths: &[String],
        controllerVersion: Option<Vec<Option<String>>>,
        versioning: bool,
        default: Option<Vec<Option<String>>>,
    ) -> Vec<RouteInfo> {
        let mut seen = HashSet::new();
        let mut modules: Vec<_> = modulePaths
            .iter()
            .map(|p| p.strip_suffix('/').unwrap_or(p))
            .filter(|p| seen.insert(*p))
            .collect();
        if modules.is_empty() {
            modules.push("");
        }
        let mut result = Vec::new();
        for controller in controllerPaths {
            let prefix = Self::normalizeGlobalPath(controller);
            let prefix = prefix.strip_suffix('/').unwrap_or(&prefix);
            for module in &modules {
                for method in methods {
                    let versions = if versioning {
                        method
                            .version
                            .as_deref()
                            .or(controllerVersion.as_deref())
                            .or(default.as_deref())
                    } else {
                        None
                    };
                    for path in &method.path {
                        let endpoint = format!("{module}{prefix}{}", Self::addLeadingSlash(path));
                        result.extend(Self::expandVersions(
                            &endpoint,
                            &method.requestMethod,
                            versions,
                        ));
                    }
                }
            }
        }
        result
    }
}
