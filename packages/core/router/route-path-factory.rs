use crate::{
    application_config::{
        ApplicationConfig, ExcludeRouteMetadata, GlobalPrefixOptions, VersioningType,
    },
    router::{
        interfaces::route_path_metadata_interface::RoutePathMetadata, utils::isRouteExcluded,
    },
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
#[derive(Default)]
struct ExclusionVersionPrefixes {
    options: Option<Arc<GlobalPrefixOptions>>,
    entries: BTreeMap<usize, Vec<String>>,
}
/// Single concrete path paired with its declared, unversioned path.
pub struct RoutePathEntry {
    pub path: String,
    pub rawPath: String,
    pub version: Option<Vec<Option<String>>>,
}
pub struct RoutePathFactory {
    applicationConfig: Arc<ApplicationConfig>,
    excludedRouteVersionPrefixes: Mutex<ExclusionVersionPrefixes>,
}
impl RoutePathFactory {
    pub fn new(applicationConfig: Arc<ApplicationConfig>) -> Self {
        Self {
            applicationConfig,
            excludedRouteVersionPrefixes: Mutex::new(ExclusionVersionPrefixes::default()),
        }
    }
    pub fn create(&self, metadata: &RoutePathMetadata, requestMethod: Option<&str>) -> Vec<String> {
        self.createEntries(metadata, requestMethod)
            .into_iter()
            .map(|entry| entry.path)
            .collect()
    }
    pub fn createEntries(
        &self,
        metadata: &RoutePathMetadata,
        requestMethod: Option<&str>,
    ) -> Vec<RoutePathEntry> {
        let options = self.applicationConfig.global_prefix_options_snapshot();
        let versions = self.getVersion(metadata);
        let uri = metadata
            .versioningOptions
            .as_ref()
            .is_some_and(|v| v.strategy.is_uri());
        let prefixes = if uri {
            versions
                .unwrap_or_else(|| vec![None])
                .into_iter()
                .map(|v| {
                    let prefix = v.as_ref().map_or(String::new(), |v| {
                        format!("/{}{v}", self.getVersionPrefix(metadata))
                    });
                    (prefix, Some(vec![v]))
                })
                .collect()
        } else {
            vec![(String::new(), versions)]
        };
        let mut result = vec![];
        for (prefix, version) in prefixes {
            let mut paths = vec![prefix.clone()];
            for part in [
                &metadata.modulePath,
                &metadata.ctrlPath,
                &metadata.methodPath,
            ] {
                // The legacy metadata type represents an absent fragment as
                // an empty Vec. An explicitly passed empty array has no paths.
                if !part.is_empty() {
                    paths = self.appendToAllIfDefined(paths, part);
                }
            }
            for path in paths {
                let version_prefix = Self::getUriVersionPrefixOfPath(&path, &prefix);
                let unversioned = &path[version_prefix.len()..];
                let matches = requestMethod
                    .filter(|_| !metadata.globalPrefix.is_empty())
                    .map(|method| {
                        options
                            .exclude
                            .iter()
                            .enumerate()
                            .filter_map(|(index, rule)| {
                                isRouteExcluded(std::slice::from_ref(rule), unversioned, method)
                                    .then_some(index)
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                let route = if metadata.globalPrefix.is_empty() {
                    path.clone()
                } else if !matches.is_empty() {
                    self.trackExcludedRoute(&matches, version_prefix, metadata, &options);
                    path.clone()
                } else {
                    let global = metadata
                        .globalPrefix
                        .strip_suffix('/')
                        .unwrap_or(&metadata.globalPrefix);
                    format!("{global}{path}")
                };
                let route = Self::leading_slash(&route);
                let path = Self::normalizePath(&route);
                let rawPath = Self::normalizePath(unversioned);
                result.push(RoutePathEntry {
                    path,
                    rawPath,
                    version: version.clone(),
                });
            }
        }
        result
    }
    // createEntries expands each URI version separately. Only strip the
    // chosen version when it ends at a segment boundary.
    fn getUriVersionPrefixOfPath<'a>(path: &str, prefix: &'a str) -> &'a str {
        match path.strip_prefix(prefix) {
            Some(rest) if rest.is_empty() || rest.starts_with('/') => prefix,
            _ => "",
        }
    }
    fn normalizePath(path: &str) -> String {
        if path.is_empty() || path == "/" {
            return "/".into();
        }
        let path = Self::leading_slash(path);
        path.strip_suffix('/').unwrap_or(&path).to_owned()
    }
    fn leading_slash(path: &str) -> String {
        if path.is_empty() || path.starts_with('/') || path.starts_with("{/") {
            path.into()
        } else {
            format!("/{path}")
        }
    }
    pub fn getVersion(&self, metadata: &RoutePathMetadata) -> Option<Vec<Option<String>>> {
        metadata
            .methodVersion
            .clone()
            .or_else(|| metadata.controllerVersion.clone())
    }
    pub fn getVersionPrefix(&self, metadata: &RoutePathMetadata) -> String {
        match metadata.versioningOptions.as_ref().map(|v| &v.strategy) {
            Some(VersioningType::UriPrefix(prefix)) => metadata
                .uriPrefix
                .clone()
                .unwrap_or_else(|| prefix.clone().unwrap_or_default()),
            Some(VersioningType::Uri) => metadata.uriPrefix.clone().unwrap_or_else(|| "v".into()),
            _ => "v".into(),
        }
    }
    pub fn appendToAllIfDefined(&self, paths: Vec<String>, fragments: &[String]) -> Vec<String> {
        paths
            .iter()
            .flat_map(|p| fragments.iter().map(move |f| Self::concatPaths(p, f)))
            .collect()
    }
    fn concatPaths(a: &str, b: &str) -> String {
        format!(
            "{}{}",
            a.strip_suffix('/').unwrap_or(a),
            Self::leading_slash(b)
        )
    }
    pub fn isExcludedFromGlobalPrefix(&self, unversioned: &str, method: &str) -> bool {
        isRouteExcluded(
            &self.applicationConfig.getGlobalPrefixOptions().exclude,
            unversioned,
            method,
        )
    }
    fn trackExcludedRoute(
        &self,
        matched: &[usize],
        prefix: &str,
        metadata: &RoutePathMetadata,
        options: &Arc<GlobalPrefixOptions>,
    ) {
        if metadata.versioningOptions.is_none() && self.applicationConfig.getVersioning().is_some()
        {
            return;
        }
        let mut tracked = self.excludedRouteVersionPrefixes.lock().unwrap();
        if !Arc::ptr_eq(
            options,
            &self.applicationConfig.global_prefix_options_snapshot(),
        ) {
            return;
        }
        if !tracked
            .options
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, options))
        {
            tracked.options = Some(options.clone());
            tracked.entries.clear();
        }
        for &index in matched {
            let v = tracked.entries.entry(index).or_default();
            if !v.iter().any(|p| p == prefix) {
                v.push(prefix.into())
            }
        }
    }
    pub fn getExcludedRoutePaths(&self) -> Vec<ExcludeRouteMetadata> {
        let options = self.applicationConfig.global_prefix_options_snapshot();
        let tracked = self.excludedRouteVersionPrefixes.lock().unwrap();
        let entries = tracked
            .options
            .as_ref()
            .filter(|old| Arc::ptr_eq(old, &options))
            .map(|_| &tracked.entries);
        options
            .exclude
            .iter()
            .enumerate()
            .flat_map(|(index, r)| {
                entries
                    .and_then(|entries| entries.get(&index))
                    .cloned()
                    .unwrap_or_else(|| vec![String::new()])
                    .into_iter()
                    .map(move |p| ExcludeRouteMetadata {
                        path: if p.is_empty() {
                            r.path.clone()
                        } else {
                            format!("{}{}", p, Self::leading_slash(&r.path))
                        },
                        method: r.method.clone(),
                    })
            })
            .collect()
    }
}
