use super::routes_mapper::RouteInfo;
use crate::{
    application_config::{ApplicationConfig, VersioningOptions},
    router::{
        interfaces::route_path_metadata_interface::RoutePathMetadata,
        route_path_factory::RoutePathFactory,
    },
};
use std::sync::Arc;
#[derive(Clone)]
pub struct RouteInfoPathExtractor {
    config: Arc<ApplicationConfig>,
    factory: Arc<RoutePathFactory>,
    servedControllerRoutes: Arc<[(String, RouteInfo)]>,
    caseSensitive: bool,
}
impl RouteInfoPathExtractor {
    pub(super) fn globalPrefix(&self) -> String {
        self.config.getGlobalPrefix()
    }
    pub fn new(source: Arc<ApplicationConfig>) -> Self {
        // A configure hook may suspend. Keep prefix, exclusions and versioning
        // consistent for all registrations built during the same refresh.
        let config = Arc::new(ApplicationConfig::default());
        let (prefix, options) = source.global_prefix_config();
        config.set_global_prefix_config(prefix, options);
        if let Some((versions, defaults)) = source.getVersioningWithDefault() {
            match defaults {
                Some(defaults) => config.enableVersioningWithDefault(versions, defaults),
                None => config.enableVersioning(versions),
            }
        }
        Self {
            factory: Arc::new(RoutePathFactory::new(config.clone())),
            config,
            servedControllerRoutes: Arc::from([]),
            caseSensitive: true,
        }
    }
    pub fn withCaseSensitivity(mut self, caseSensitive: bool) -> Self {
        self.caseSensitive = caseSensitive;
        self
    }
    /// Use the routes already discovered by the router, not another scan of macro descriptors.
    pub fn withControllerRoutes(
        mut self,
        routes: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
    ) -> Self {
        if self.config.getGlobalPrefix().is_empty()
            || self.config.getGlobalPrefixOptions().exclude.is_empty()
        {
            self.servedControllerRoutes = Arc::from([]);
            return self;
        }
        let mapper = super::routes_mapper::RoutesMapper;
        self.servedControllerRoutes = routes
            .iter()
            .filter_map(|route| {
                route
                    .rawPath
                    .as_ref()
                    .map(|raw| (raw.clone(), mapper.mapRouteToRouteInfo(route)))
            })
            .collect();
        self
    }
    // The adapter uses "$" to mark exact roots. Native middleware uses
    // typed RouteInfo entries so it never has to guess whether "$" is literal.
    pub fn extractPathsFrom(&self, route: &RouteInfo) -> Vec<String> {
        self.extractMountPathsFrom(route)
            .into_iter()
            .map(toMountPath)
            .collect()
    }
    fn extractMountPathsFrom(&self, route: &RouteInfo) -> Vec<String> {
        if !Self::isAWildcard(&route.path) {
            return self
                .extractPathFrom(route)
                .into_iter()
                .map(escapeEndOfPath)
                .collect();
        }
        let (prefix, options) = self.config.global_prefix_config();
        let prefix = prefixPath(&prefix);
        let versioning = self.config.getVersioningOptions();
        let uri = versioning.as_ref().is_some_and(|v| v.strategy.is_uri());
        let version_prefix = self.factory.getVersionPrefix(&RoutePathMetadata {
            versioningOptions: versioning,
            ..Default::default()
        });
        let versions = if uri {
            wildcardVersionLimit(route)
        } else {
            None
        };
        let mut paths = self.extractVersionPathFrom(versions);
        let mut entries = Vec::new();
        for version in &paths {
            let root = format!("{prefix}{version}");
            if !root.is_empty() {
                entries.push(format!("{root}$"));
            }
            entries.push(format!("{root}{}", leadingSlash(&route.path)));
        }
        if uri && versions.is_none() {
            paths.push(format!("/{version_prefix}:nestUriVersion"));
        }
        for excluded in &options.exclude {
            let path = leadingSlash(&excluded.path);
            let parent = path.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
            let trailing = isExcludedWithTrailingSlash(excluded, parent);
            for base in std::iter::once(path.as_str()).chain(trailing.then_some(parent)) {
                for version in &paths {
                    entries.push(escapeEndOfPath(format!("{version}{base}")));
                }
            }
        }
        if !prefix.is_empty() && !options.exclude.is_empty() {
            for (raw, target) in self.servedControllerRoutes.iter() {
                if Self::coveredMethod(route.method.as_deref(), target.method.as_deref()).is_none()
                    || !self
                        .factory
                        .isExcludedFromGlobalPrefix(raw, target.method.as_deref().unwrap_or("ALL"))
                {
                    continue;
                }
                for v in self.extractVersionPathFrom(target.version.as_deref()) {
                    if versions.is_none() || paths.contains(&v) {
                        entries.push(escapeEndOfPath(format!("{v}{}", toMountablePath(raw))));
                    }
                }
            }
        }
        let mut seen = std::collections::HashSet::new();
        entries.retain(|entry| seen.insert(entry.clone()));
        entries
    }
    fn extractVersionPathFrom(&self, versions: Option<&[Option<String>]>) -> Vec<String> {
        let options = self.config.getVersioningOptions().filter(|o| o.strategy.is_uri());
        if options.is_none() || versions.is_none_or(<[_]>::is_empty) {
            return vec![String::new()];
        }
        let prefix = self.factory.getVersionPrefix(&RoutePathMetadata {
            versioningOptions: options,
            ..Default::default()
        });
        versions
            .unwrap()
            .iter()
            .map(|v| {
                v.as_ref()
                    .map_or_else(String::new, |v| leadingSlash(&format!("{prefix}{v}")))
            })
            .collect()
    }
    fn extractNonWildcardPathsFrom(&self, route: &RouteInfo) -> Vec<String> {
        let snapshot = self.config.getVersioningWithDefault();
        let controllerVersion = Self::unversionedRouteDefaults(snapshot.as_ref());
        let versioningOptions = snapshot.map(|(options, _)| options);
        self.factory.create(
            &RoutePathMetadata {
                globalPrefix: self.config.getGlobalPrefix(),
                methodPath: vec![route.path.clone()],
                // An empty URI version array mounts middleware on the bare path.
                controllerVersion: route
                    .version
                    .clone()
                    .or(controllerVersion)
                    .filter(|versions| !versions.is_empty()),
                versioningOptions,
                ..Default::default()
            },
            route.method.as_deref().or(Some("ALL")),
        )
    }
    fn getVersionOfUnversionedRoutes(&self) -> Option<Vec<Option<String>>> {
        Self::unversionedRouteDefaults(self.config.getVersioningWithDefault().as_ref())
    }
    fn unversionedRouteDefaults(
        snapshot: Option<&(
            crate::application_config::VersioningOptions,
            Option<Vec<Option<String>>>,
        )>,
    ) -> Option<Vec<Option<String>>> {
        let (options, defaults) = snapshot?;
        if !options.strategy.is_uri() {
            return None;
        }
        let defaults = defaults.as_ref()?;
        let mut result = vec![None];
        for version in defaults {
            if !result.contains(version) {
                result.push(version.clone());
            }
        }
        Some(result)
    }
    pub fn extractPathFrom(&self, route: &RouteInfo) -> Vec<String> {
        if route.version.is_none() && Self::isAWildcard(&route.path) {
            return vec![if route.path.starts_with('/') {
                route.path.clone()
            } else {
                format!("/{}", route.path)
            }];
        }
        let versions = route
            .version
            .clone()
            .or_else(|| self.getVersionOfUnversionedRoutes());
        let prefix = if self
            .factory
            .isExcludedFromGlobalPrefix(&route.path, route.method.as_deref().unwrap_or("ALL"))
        {
            String::new()
        } else {
            prefixPath(&self.config.getGlobalPrefix())
        };
        let path = leadingSlash(&route.path);
        self.extractVersionPathFrom(versions.as_deref())
            .into_iter()
            .map(|v| format!("{prefix}{v}{path}"))
            .collect()
    }
    fn isAWildcard(path: &str) -> bool {
        matches!(path, "*" | "(.*)" | "/(.*)")
            || path.starts_with("/*")
            || path
                .strip_prefix("/{")
                .is_some_and(|rest| rest.contains('}'))
    }
    /// Mount a logical route and any concrete global-prefix exclusion it covers.
    /// Dynamic controller mounts require a bounded pattern-inclusion proof.
    pub fn extractMountRoutesFrom(&self, route: &RouteInfo) -> Vec<RouteInfo> {
        let mut served = if Self::isAWildcard(&route.path) {
            self.extractWildcardMountRoutesFrom(route)
        } else {
            let mut candidates = vec![route.clone()];
            candidates.extend(self.extractExcludedRoutesCoveredBy(route));
            self.toServedRoutes(candidates, Self::extractNonWildcardPathsFrom)
        };
        for additional in self.coveredControllerRoutes(route, true) {
            if !served.contains(&additional) {
                served.push(additional);
            }
        }
        served
    }
    fn extractWildcardMountRoutesFrom(&self, route: &RouteInfo) -> Vec<RouteInfo> {
        let prefix = self.config.getGlobalPrefix();
        let prefix = prefix.trim_matches('/');
        let prefix = if prefix.is_empty() {
            String::new()
        } else {
            format!("/{prefix}")
        };
        let versioningOptions = self.config.getVersioningOptions().filter(|v| v.strategy.is_uri());
        let usesUriVersioning = versioningOptions.is_some();
        let versions = wildcardVersionLimit(route);
        let versionPrefix = self.factory.getVersionPrefix(&RoutePathMetadata {
            versioningOptions,
            ..Default::default()
        });
        let versionPaths = match (usesUriVersioning, versions) {
            (true, Some(versions)) => versions
                .iter()
                .flatten()
                .map(|version| format!("/{versionPrefix}{version}"))
                .collect::<Vec<_>>(),
            _ => vec![String::new()],
        };
        let mut served = Vec::new();
        for path in &versionPaths {
            let base = format!("{prefix}{path}");
            if !base.is_empty() {
                // A method on a literal path requests an exact mount in Core.
                served.push(RouteInfo {
                    path: base.clone(),
                    method: Some(route.method.as_deref().unwrap_or("ALL").into()),
                    ..route.clone()
                });
            }
            served.push(RouteInfo {
                path: format!("{base}/{}", route.path.trim_start_matches('/')),
                ..route.clone()
            });
        }
        if prefix.is_empty() {
            return served;
        }
        let mut exclusionPaths = versionPaths;
        if usesUriVersioning && versions.is_none() {
            exclusionPaths.push(format!("/{versionPrefix}:nestUriVersion"));
        }
        for excluded in self.coveredExclusions(route, true) {
            for versionPath in &exclusionPaths {
                let path = format!("{versionPath}/{}", excluded.path.trim_start_matches('/'));
                let entry = RouteInfo {
                    path,
                    ..excluded.clone()
                };
                if !served.contains(&entry) {
                    served.push(entry);
                }
            }
        }
        served
    }
    /// Inclusion can use the router's known served routes; never use this to broaden an exclusion.
    pub fn extractControllerRoutesCoveredBy(&self, route: &RouteInfo) -> Vec<RouteInfo> {
        if Self::isAWildcard(&route.path) {
            return vec![];
        }
        self.coveredControllerRoutes(route, false)
    }
    fn coveredControllerRoutes(&self, route: &RouteInfo, served: bool) -> Vec<RouteInfo> {
        use super::utils::CompiledRoute;
        if self.servedControllerRoutes.is_empty() {
            return vec![];
        }
        let wildcard = Self::isAWildcard(&route.path);
        let outside = self
            .factory
            .isExcludedFromGlobalPrefix(&route.path, route.method.as_deref().unwrap_or("ALL"));
        let Ok(compiled) = CompiledRoute::new(route.clone()).map(|r| r.withCaseSensitivity(false))
        else {
            return vec![];
        };
        let versions = if wildcard {
            wildcardVersionLimit(route).map(<[Option<String>]>::to_vec)
        } else {
            route
                .version
                .clone()
                .or_else(|| self.getVersionOfUnversionedRoutes())
        };
        let allowed = self.extractVersionPathFrom(versions.as_deref());
        let mut covered = Vec::new();
        for (raw, target) in self.servedControllerRoutes.iter() {
            let Some(method) =
                Self::coveredMethod(route.method.as_deref(), target.method.as_deref())
            else {
                continue;
            };
            let excluded = self
                .factory
                .isExcludedFromGlobalPrefix(raw, target.method.as_deref().unwrap_or("ALL"));
            if (wildcard && !excluded) || (!wildcard && excluded == outside) {
                continue;
            }
            if !(wildcard && versions.is_none())
                && !self
                    .extractVersionPathFrom(target.version.as_deref())
                    .iter()
                    .any(|v| allowed.contains(v))
            {
                continue;
            }
            if !wildcard {
                let sample = crate::adapters::HttpRequest::new(&method, raw);
                if !isMountable(raw) || !compiled.matches(&sample).unwrap_or(false) {
                    continue;
                }
            }
            let path = if !served {
                raw.clone()
            } else if wildcard && !isMountable(raw) {
                format!(
                    "{}{}",
                    target.path.strip_suffix(raw).unwrap_or(""),
                    toMountablePath(raw)
                )
            } else {
                target.path.clone()
            };
            covered.push(RouteInfo {
                path,
                method: Some(method),
                version: target.version.clone(),
            });
        }
        covered
    }
    fn coveredMethod(mount: Option<&str>, served: Option<&str>) -> Option<String> {
        use crate::router::utils::isRequestMethodAll;
        let (a, b) = (mount.unwrap_or("ALL"), served.unwrap_or("ALL"));
        if isRequestMethodAll(mount) {
            Some(b.into())
        } else if isRequestMethodAll(served) || a.eq_ignore_ascii_case(b) {
            Some(a.to_ascii_uppercase())
        } else if a.eq_ignore_ascii_case("GET") && b.eq_ignore_ascii_case("HEAD") {
            Some("HEAD".into())
        } else {
            None
        }
    }
    fn toServedRoutes(
        &self,
        candidates: Vec<RouteInfo>,
        extract: fn(&Self, &RouteInfo) -> Vec<String>,
    ) -> Vec<RouteInfo> {
        let mut result = Vec::new();
        for route in candidates {
            for path in extract(self, &route) {
                let served = RouteInfo {
                    path,
                    ..route.clone()
                };
                if !result.contains(&served) {
                    result.push(served);
                }
            }
        }
        result
    }
    /// Logical routes covered by a mount. Unlike a controller lookup this
    /// comparison is anchored even for string mounts (path-to-regexp end=true).
    pub fn extractExcludedRoutesCoveredBy(&self, route: &RouteInfo) -> Vec<RouteInfo> {
        if Self::isAWildcard(&route.path) {
            return vec![];
        }
        self.coveredExclusions(route, true)
    }
    pub(super) fn mountSingle(&self, route: &RouteInfo) -> Vec<RouteInfo> {
        if Self::isAWildcard(&route.path) {
            return self.extractMountRoutesFrom(route);
        }
        // Standalone native builders have no controller table to expand a
        // catch-all root from. Preserve method-specific unprefixed endpoints.
        if route.method.is_none()
            && route.path == "/"
            && self.servedControllerRoutes.is_empty()
            && !self.globalPrefix().is_empty()
        {
            let mut candidates = vec![route.clone()];
            candidates.extend(
                self.config
                    .getGlobalPrefixOptions()
                    .exclude
                    .into_iter()
                    .filter(|r| super::utils::isStaticPath(&r.path))
                    .map(|r| RouteInfo {
                        path: leadingSlash(&r.path),
                        method: r.method.or(Some("ALL".into())),
                        version: route.version.clone(),
                    }),
            );
            return self.toServedRoutes(candidates, Self::extractNonWildcardPathsFrom);
        }
        self.toServedRoutes(vec![route.clone()], Self::extractNonWildcardPathsFrom)
    }
    fn coveredExclusions(&self, route: &RouteInfo, mount: bool) -> Vec<RouteInfo> {
        use super::utils::{CompiledRoute, isStaticPath};
        use crate::router::utils::isRequestMethodAll;
        let mut source = route.clone();
        if !Self::isAWildcard(&route.path)
            && self
                .factory
                .isExcludedFromGlobalPrefix(&route.path, route.method.as_deref().unwrap_or("ALL"))
        {
            return vec![];
        }
        if source.method.is_none() {
            source.method = Some("ALL".into());
        }
        if !mount {
            source.path = source.path.trim_end_matches('/').to_owned();
            if source.path.is_empty() {
                source.path.push('/');
            }
        }
        let Ok(compiled) =
            CompiledRoute::new(source).map(|r| r.withCaseSensitivity(!mount && self.caseSensitive))
        else {
            return vec![];
        };
        let wildcardMount = mount && Self::isAWildcard(&route.path);
        let mut result = Vec::new();
        for excluded in self.config.getGlobalPrefixOptions().exclude {
            // Never broaden an exclusion based on a regex overlap or on a dynamic declaration.
            let staticPath = isStaticPath(&excluded.path);
            let trailing = isExcludedWithTrailingSlash(&excluded, &route.path);
            if !staticPath && !wildcardMount && !trailing {
                continue;
            }
            let method = if isRequestMethodAll(excluded.method.as_deref()) {
                route.method.clone()
            } else if isRequestMethodAll(route.method.as_deref())
                || excluded
                    .method
                    .as_deref()
                    .zip(route.method.as_deref())
                    .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b))
            {
                excluded.method.clone()
            } else {
                continue;
            };
            if trailing {
                result.push(RouteInfo {
                    path: format!("{}/", leadingSlash(&route.path).trim_end_matches('/')),
                    method: method.or(Some("ALL".into())),
                    version: route.version.clone(),
                });
                continue;
            }
            let covered = if !staticPath {
                compiled.coversPathPattern(&excluded.path)
            } else {
                let request = crate::adapters::HttpRequest::new(
                    method
                        .as_deref()
                        .filter(|m| *m != "ALL" && *m != "-1")
                        .unwrap_or("GET"),
                    if mount {
                        leadingSlash(&excluded.path)
                    } else {
                        format!("/{}", excluded.path.trim_matches('/'))
                    },
                );
                compiled.matches(&request).unwrap_or(false)
            };
            if covered {
                // A concrete route here must remain exact even when the original mount was a subtree.
                result.push(RouteInfo {
                    path: leadingSlash(&excluded.path),
                    method: method.or(Some("ALL".into())),
                    version: route.version.clone(),
                });
            }
        }
        result
    }
    pub fn extractExclusionsFrom(&self, route: &RouteInfo) -> Vec<RouteInfo> {
        let mut candidates = vec![route.clone()];
        if !Self::isAWildcard(&route.path) {
            candidates.extend(self.coveredExclusions(route, false));
        }
        self.toServedRoutes(candidates, Self::extractPathFrom)
    }
    pub fn getVersioningOptions(&self) -> Option<VersioningOptions> {
        self.config.getVersioningOptions()
    }
}

fn wildcardVersionLimit(route: &RouteInfo) -> Option<&[Option<String>]> {
    route
        .version
        .as_deref()
        .filter(|versions| !versions.is_empty() && versions.iter().all(Option::is_some))
}

fn leadingSlash(path: &str) -> String {
    if path.is_empty() || path.starts_with('/') || path.starts_with("{/") {
        path.to_owned()
    } else {
        format!("/{path}")
    }
}
fn prefixPath(prefix: &str) -> String {
    let mut path = leadingSlash(prefix);
    if path.ends_with('/') {
        path.pop();
    }
    path
}
fn isExcludedWithTrailingSlash(
    rule: &crate::application_config::ExcludeRouteMetadata,
    path: &str,
) -> bool {
    let path = prefixPath(path);
    if path.is_empty() {
        return false;
    }
    let Ok(pattern) = crate::router::route_conflict_detector::RoutePattern::compile(&rule.path)
    else {
        return false;
    };
    let matches = |s: &str| {
        pattern
            .matchesExclusion(s, false, true, None)
            .unwrap_or(false)
    };
    matches(&format!("{path}/")) && !matches(&path)
}
fn escapeEndOfPath(mut path: String) -> String {
    if path.ends_with('$') {
        path.push('/');
    }
    path
}
fn toMountPath(mut path: String) -> String {
    if path.len() > 1
        && path.ends_with('/')
        && crate::router::legacy_route_converter::LegacyRouteConverter::tryConvert(&path, false)
            .ends_with("}/")
    {
        path.pop();
    }
    path
}
pub(crate) fn isMountable(path: &str) -> bool {
    crate::router::route_conflict_detector::RoutePattern::compileMiddleware(path).is_ok()
}
pub(crate) fn toMountablePath(path: &str) -> String {
    if isMountable(path) {
        return path.to_owned();
    }
    let root = path
        .split('/')
        .take_while(|s| super::utils::isStaticPath(s))
        .collect::<Vec<_>>()
        .join("/");
    format!("{root}{{/*path}}")
}
