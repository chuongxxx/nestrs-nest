use crate::{
    adapters::HttpRequest,
    application_config::{ApplicationConfig, RouteResolutionStrategy},
    router::{
        interfaces::{
            resolved_route_interface::ResolvedRoute,
            route_path_metadata_interface::RoutePathMetadata,
        },
        paths_explorer::{PathsExplorer, RouteDefinition},
        route_conflict_detector::RouteConflictDetector,
        route_path_factory::RoutePathFactory,
        route_specificity_sorter::RouteSpecificitySorter,
    },
};
use std::sync::Arc;
pub(crate) fn validateMethod(method: &str) -> Result<(), String> {
    if method.is_empty()
        || !method
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    {
        return Err("invalid HTTP method token".into());
    }
    Ok(())
}
pub struct RouterExplorer {
    scanner: crate::metadata_scanner::MetadataScanner,
    config: Arc<ApplicationConfig>,
    pathFactory: RoutePathFactory,
}
impl RouterExplorer {
    pub fn new(config: Arc<ApplicationConfig>) -> Self {
        Self {
            scanner: Default::default(),
            pathFactory: RoutePathFactory::new(config.clone()),
            config,
        }
    }
    pub fn explorePrototype(
        &self,
        prototype: &Arc<crate::metadata_scanner::Prototype>,
        methods: &[RouteDefinition],
        metadata: &RoutePathMetadata,
    ) -> Result<Vec<ResolvedRoute>, String> {
        let methods = PathsExplorer::new(&self.scanner).scanForPaths(prototype, methods);
        self.explore(&methods, metadata)
    }
    pub fn explore(
        &self,
        methods: &[RouteDefinition],
        metadata: &RoutePathMetadata,
    ) -> Result<Vec<ResolvedRoute>, String> {
        let mut routes = vec![];
        let app_versioning = self.config.getVersioningWithDefault();
        for method in PathsExplorer.scanForPaths(methods) {
            let mut m = metadata.clone();
            if m.globalPrefix.is_empty() {
                m.globalPrefix = self.config.getGlobalPrefix();
            }
            let default_version = if let Some(options) = &m.versioningOptions {
                (!options.defaultVersion.is_empty())
                    .then(|| options.defaultVersion.iter().cloned().map(Some).collect())
            } else if let Some((options, defaults)) = &app_versioning {
                m.versioningOptions = Some(options.clone());
                defaults.clone()
            } else {
                None
            };
            if m.controllerVersion.is_none() {
                m.controllerVersion = default_version;
            }
            m.methodPath = method.path.clone();
            m.methodVersion = method.version.clone().or(m.methodVersion);
            for entry in self
                .pathFactory
                .createEntries(&m, Some(&method.requestMethod))
            {
                let mut route = ResolvedRoute::new(
                    &method.requestMethod,
                    entry.path,
                    method.targetCallback.clone(),
                )?;
                route.rawPath = Some(entry.rawPath);
                route.version = entry.version;
                route.methodVersion = m.methodVersion.clone();
                route.controllerVersion = m.controllerVersion.clone();
                route.filters = method.filters.clone();
                routes.push(route)
            }
        }
        Ok(routes)
    }
    pub(crate) fn getExcludedRoutePaths(&self) -> Vec<crate::middleware::RouteInfo> {
        self.pathFactory
            .getExcludedRoutePaths()
            .into_iter()
            .map(|route| crate::middleware::RouteInfo::new(route.path, route.method.as_deref()))
            .collect()
    }
    pub fn registerRoutes(&self, routes: Vec<ResolvedRoute>) -> Result<Vec<ResolvedRoute>, String> {
        self.prepareRoutes(routes, true, true)
    }
    pub fn registerRoutesForAdapter(
        &self,
        mut routes: Vec<ResolvedRoute>,
        adapter: &dyn crate::adapters::AbstractHttpAdapter,
    ) -> Result<Vec<ResolvedRoute>, String> {
        for route in &mut routes {
            route.path = adapter.normalizePath(&route.path);
        }
        self.prepareRoutes(
            routes,
            adapter.isRouteOrderSensitive(),
            adapter.getRouteMatchingOptions().caseSensitive,
        )
    }
    fn prepareRoutes(
        &self,
        mut routes: Vec<ResolvedRoute>,
        orderSensitive: bool,
        caseSensitive: bool,
    ) -> Result<Vec<ResolvedRoute>, String> {
        for route in &mut routes {
            route.method.make_ascii_uppercase();
            validateMethod(&route.method)?;
            crate::router::router_execution_context::RouterExecutionContext::validateMetadata(
                &route.handler,
            )?;
            route.pattern =
                crate::router::route_conflict_detector::RoutePattern::compile(&route.path)?;
            if route.hostMatcher.is_some() && route.host.is_some() {
                return Err("host pattern and host matcher cannot be combined on one route".into());
            }
            route.hostPattern = Self::compileHost(route.host.as_deref())?;
        }
        let mut declarationOrder: Vec<usize> = (0..routes.len()).collect();
        let shouldSort = orderSensitive
            && self.config.getRouteResolutionStrategy()
                == Some(RouteResolutionStrategy::Specificity);
        if shouldSort {
            let entries: Vec<_> = routes.into_iter().enumerate().collect();
            let sorted = RouteSpecificitySorter::sort(&entries, |(_, route)| &route.path);
            (declarationOrder, routes) = sorted.into_iter().unzip();
        }
        let Some(policy) = self.config.getRouteConflictPolicy() else {
            return Ok(routes);
        };
        let versioning = self.config.getVersioningOptions();
        let mut conflicts =
            RouteConflictDetector::detect(&routes, versioning.as_ref(), caseSensitive);
        use super::interfaces::route_conflict_interface::RouteConflictKind;
        let skipped = if !orderSensitive {
            conflicts
                .iter()
                .filter(|c| c.kind == RouteConflictKind::Duplicate)
                .map(|c| c.shadowed)
                .collect::<std::collections::HashSet<_>>()
        } else {
            Default::default()
        };
        if shouldSort {
            conflicts =
                RouteConflictDetector::filterSortResolvedShadows(conflicts, &declarationOrder);
        } else if !orderSensitive {
            conflicts.retain(|c| {
                c.kind == RouteConflictKind::Duplicate
                    || if caseSensitive {
                        RouteConflictDetector::pathsHaveSameShape(
                            &routes[c.winner].path,
                            &routes[c.shadowed].path,
                        )
                    } else {
                        RouteConflictDetector::pathsHaveSameShape(
                            &routes[c.winner].path.to_ascii_lowercase(),
                            &routes[c.shadowed].path.to_ascii_lowercase(),
                        )
                    }
            });
        }
        RouteConflictDetector::handle(&conflicts, Some(policy))?;
        Ok(routes
            .into_iter()
            .enumerate()
            .filter_map(|(i, r)| (!skipped.contains(&i)).then_some(r))
            .collect())
    }
    /// Compile host patterns once during route registration, using the existing
    /// path-to-regexp-style engine with a single segment and literal dots.
    pub(crate) fn compileHost(
        host: Option<&str>,
    ) -> Result<Option<crate::router::route_conflict_detector::RoutePattern>, String> {
        let Some(host) = host.filter(|h| !h.is_empty()) else {
            return Ok(None);
        };
        if host.starts_with('[') {
            if crate::adapters::http_adapter::requestHostname(host).is_none() {
                return Err("invalid IPv6 controller host".into());
            }
            return Ok(None);
        }
        if host
            .bytes()
            .any(|b| !b.is_ascii_graphic() || b"/@%?#\\,".contains(&b))
        {
            return Err("invalid controller host pattern".into());
        }
        crate::router::route_conflict_detector::RoutePattern::compile(&format!("/{host}")).map(Some)
    }
    pub fn applyHostFilter(route: &ResolvedRoute, req: &HttpRequest) -> bool {
        let hostname = crate::adapters::http_adapter::requestHostnameFromRequest(req);
        Self::matchHost(route, hostname.as_deref())
            .ok()
            .flatten()
            .is_some()
    }
    /// Match and return the captures for @HostParam; do not publish them until
    /// the route's path and method also match. Supports optional host groups.
    pub fn matchHost(
        route: &ResolvedRoute,
        hostname: Option<&str>,
    ) -> Result<Option<std::collections::BTreeMap<String, crate::adapters::HttpValue>>, String>
    {
        if let Some(matcher) = &route.hostMatcher {
            return matcher.matches(hostname.unwrap_or_default());
        }
        if let Some(list) = &route.hostList {
            for (host, pattern) in list.iter() {
                if let Some(values) = Self::matchPattern(Some(host), pattern.as_ref(), hostname)? {
                    return Ok(Some(values));
                }
            }
            return Ok(None);
        }
        Self::matchPattern(route.host.as_deref(), route.hostPattern.as_ref(), hostname)
    }
    pub(crate) fn matchPattern(
        host: Option<&str>,
        pattern: Option<&super::route_conflict_detector::RoutePattern>,
        hostname: Option<&str>,
    ) -> Result<Option<super::interfaces::resolved_route_interface::HostCaptures>, String> {
        let Some(host) = host.filter(|h| !h.is_empty()) else {
            return Ok(Some(Default::default()));
        };
        let Some(hostname) = hostname else {
            return Ok(None);
        };
        if host.starts_with('[') {
            return Ok(crate::adapters::http_adapter::requestHostname(host)
                .is_some_and(|h| h.eq_ignore_ascii_case(hostname))
                .then(Default::default));
        }
        if hostname.starts_with('[') {
            return Ok(None);
        }
        let compiled;
        let pattern = match pattern {
            Some(pattern) => pattern,
            None => {
                compiled = Self::compileHost(Some(host))?.ok_or("invalid host pattern")?;
                &compiled
            }
        };
        pattern.matches(&format!("/{hostname}"), false)
    }
    pub fn applyVersionFilter(&self, route: &ResolvedRoute, req: &HttpRequest) -> bool {
        crate::middleware::utils::matchesRequestedVersion(
            req,
            self.config.getVersioningOptions().as_ref(),
            &route.version,
            false,
        )
    }
}
