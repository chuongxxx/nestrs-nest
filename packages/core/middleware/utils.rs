use super::routes_mapper::RouteInfo;
pub fn assignToken(name: Option<&str>) -> String {
    name.map(str::to_owned)
        .unwrap_or_else(nest_common::utils::random_string_generator::randomStringGenerator)
}
pub fn copyMetadata(
    source: &[nest_common::NativeMetadataEntry],
) -> Vec<nest_common::NativeMetadataEntry> {
    source
        .iter()
        .filter(|entry| matches!(entry.method.as_deref(), None | Some("use" | "r#use")))
        .cloned()
        .collect()
}
use crate::{
    adapters::HttpRequest,
    application_config::{VersioningOptions, VersioningType},
    router::{
        route_conflict_detector::RoutePattern,
        utils::{isRequestMethodAll, matchesExcludedPath, toExcludedPathMatcher},
    },
};
pub fn isStaticPath(path: &str) -> bool {
    !path.contains([
        ':', '*', '?', '+', '(', ')', '[', ']', '{', '}', '!', '\\', '$',
    ])
}
pub fn stripEndSlashes(path: &str) -> &str {
    path.trim_end_matches('/')
}
/// For exclusions, ambiguous targets must run the middleware, not bypass it.
/// This is conservative for the native router and proxies with different normalization.
pub fn isSafeExclusionPath(path: &str) -> bool {
    if !path.starts_with('/') || path.contains('#') {
        return false;
    }
    let pathname = path.split('?').next().unwrap_or(path);
    if pathname.contains([';', '\\', '\n', '\r', '\u{2028}', '\u{2029}'])
        || pathname.contains("//")
        || pathname.split('/').any(|p| p == "." || p == "..")
    {
        return false;
    }
    if pathname.bytes().any(|b| b.is_ascii_control()) {
        return false;
    }
    let bytes = pathname.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            i += 1;
            continue;
        }
        let Some(hex) = bytes.get(i + 1..i + 3) else {
            return false;
        };
        let Some(high) = (hex[0] as char).to_digit(16) else {
            return false;
        };
        let Some(low) = (hex[1] as char).to_digit(16) else {
            return false;
        };
        let decoded = (high * 16 + low) as u8;
        // `%25` can be decoded twice by a proxy. Encoded delimiters and
        // controls must never turn a protected path into an excluded one.
        if decoded.is_ascii_control() || b"./\\;?%#".contains(&decoded) {
            return false;
        }
        i += 3;
    }
    if !pathname.contains('%') {
        return true;
    }
    if crate::router::route_conflict_detector::decode(pathname).is_err() {
        return false;
    }
    let lower = pathname.to_ascii_lowercase();
    !["%e2%80%a8", "%e2%80%a9"].iter().any(|x| lower.contains(x))
}
/// Separators inside quoted strings and escaped quotes are not delimiters.
fn splitOutsideQuotes(value: &str, separator: char) -> Vec<&str> {
    let mut result = Vec::new();
    let (mut start, mut quoted, mut escaped) = (0, false, false);
    for (i, ch) in value.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if quoted && ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            quoted = !quoted;
        } else if !quoted && ch == separator {
            result.push(&value[start..i]);
            start = i + ch.len_utf8();
        }
    }
    result.push(&value[start..]);
    result
}
pub fn getMediaTypeVersion<'a>(
    headers: impl IntoIterator<Item = &'a str>,
    key: &str,
) -> Option<String> {
    for header in headers {
        for media in splitOutsideQuotes(header, ',') {
            for parameter in splitOutsideQuotes(media, ';').into_iter().skip(1) {
                // ECMAScript trim includes BOM and excludes NEXT LINE.
                let parameter = parameter.trim_matches(|c: char| {
                    nest_common::utils::shared::isJsWhitespace(c)
                });
                if let Some(version) = parameter.strip_prefix(key) {
                    if version == "\"" {
                        return Some(String::new());
                    }
                    if let Some(quoted) =
                        version.strip_prefix('"').and_then(|v| v.strip_suffix('"'))
                    {
                        let mut value = String::new();
                        let mut chars = quoted.chars();
                        while let Some(ch) = chars.next() {
                            value.push(if ch == '\\' {
                                chars.next().unwrap_or(ch)
                            } else {
                                ch
                            });
                        }
                        return Some(value);
                    }
                    return Some(version.to_owned());
                }
            }
        }
    }
    None
}
/// Freeze custom extraction once for the owned request entering dispatch.
/// Security, routing and middleware then see the same ordered versions.
pub(crate) fn prepareRequestedVersions(
    req: &mut HttpRequest,
    options: Option<&VersioningOptions>,
) -> Result<(), String> {
    req.preparedVersion = None;
    if let Some(VersioningType::CustomExtractor(extractor)) = options.map(|o| &o.strategy) {
        let versions =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| extractor.extract(req)))
                .map_err(|_| "version extractor panicked".to_owned())?;
        req.preparedVersion = Some((extractor.clone(), versions));
    }
    Ok(())
}
/// None means unsupported custom extractor, not the same as an empty version request.
pub fn getRequestedVersions(req: &HttpRequest, options: &VersioningOptions) -> Option<Vec<String>> {
    match &options.strategy {
        VersioningType::Uri | VersioningType::UriPrefix(_) => Some(Vec::new()),
        VersioningType::Header(header) => Some(req.headerValues(header).cloned().collect()),
        VersioningType::MediaType(key) => Some(
            getMediaTypeVersion(req.headerValues("accept").map(String::as_str), key)
                .into_iter()
                .collect(),
        ),
        VersioningType::Custom => None,
        VersioningType::CustomExtractor(extractor) => match &req.preparedVersion {
            Some((prepared, versions)) if prepared == extractor => Some(versions.clone()),
            _ => std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| extractor.extract(req)))
                .ok(),
        },
    }
}
/// Evaluate versions once per request. For an exclusion all requested versions must
/// be covered. A mixed neutral/versioned exclusion must not cover unrelated versions.
pub fn createRequestedVersionMatcher<'a>(
    req: &'a HttpRequest,
    options: Option<&'a VersioningOptions>,
) -> impl FnMut(&Option<Vec<Option<String>>>) -> bool + 'a {
    let mut requested = None;
    move |version| {
        let Some(options) = options.filter(|o| !o.strategy.is_uri()) else {
            return true;
        };
        let Some(versions) = version else {
            return true;
        };
        if versions.len() == 1 && versions[0].is_none() {
            return true;
        }
        let requested = requested.get_or_insert_with(|| getRequestedVersions(req, options));
        let Some(requested) = requested else {
            return false;
        };
        if requested.is_empty() {
            versions.iter().any(Option::is_none)
        } else {
            requested
                .iter()
                .all(|v| versions.iter().flatten().any(|x| x == v))
        }
    }
}
/// Native adapter route selection, shared by router and middleware inclusion.
pub fn matchesRequestedVersion(
    req: &HttpRequest,
    options: Option<&VersioningOptions>,
    version: &Option<Vec<Option<String>>>,
    unversionedMatches: bool,
) -> bool {
    let Some(options) = options.filter(|o| !o.strategy.is_uri()) else {
        return true;
    };
    let Some(versions) = version else {
        return unversionedMatches;
    };
    if versions.len() == 1 && versions[0].is_none() {
        return true;
    }
    getRequestedVersions(req, options).is_some_and(|requested| {
        if requested.is_empty() {
            versions.iter().any(Option::is_none)
        } else {
            requested
                .iter()
                .any(|v| versions.iter().flatten().any(|x| x == v))
        }
    })
}
#[derive(Clone)]
pub struct CompiledRoute {
    // All served aliases and versions of one logical route share this identity.
    pub(crate) logical: Option<std::sync::Arc<RouteInfo>>,
    matching: crate::adapters::HttpRouteMatchingOptions,
    pub(crate) info: RouteInfo,
    pattern: RoutePattern,
    pub(super) rawTarget: bool,
    prefix: bool,
    caseSensitive: bool,
    pathOptions: crate::adapters::HttpSecurityRouteMatchingOptions,
}
impl CompiledRoute {
    pub fn new(info: RouteInfo) -> Result<Self, String> {
        // Bare string `forRoutes` covers children as well; an explicit method is exact.
        let prefix = info.method.is_none() && isStaticPath(&info.path);
        let pattern = RoutePattern::compileMiddleware(&info.path)?;
        Ok(Self {
            rawTarget: false,
            logical: None,
            matching: Default::default(),
            info,
            pattern,
            prefix,
            caseSensitive: true,
            pathOptions: crate::adapters::HttpSecurityRouteMatchingOptions {
                ignoreTrailingSlash: true,
                maxParamLength: None,
            },
        })
    }
    pub fn withCaseSensitivity(mut self, caseSensitive: bool) -> Self {
        self.matching.caseSensitive = caseSensitive;
        self.caseSensitive = caseSensitive;
        self
    }
    pub(crate) fn withMatchingOptions(
        mut self,
        options: crate::adapters::HttpRouteMatchingOptions,
    ) -> Self {
        self.matching = options;
        self.caseSensitive = options.caseSensitive
            || (options.caseSensitiveParamSuffix && self.pattern.hasCasedTextAfterParam());
        self
    }
    pub(crate) fn withPathOptions(
        mut self,
        options: crate::adapters::HttpSecurityRouteMatchingOptions,
    ) -> Self {
        self.pathOptions = options;
        self
    }
    pub fn routeInfo(&self) -> &RouteInfo {
        &self.info
    }
    /// A dynamic served path is itself a pattern, not a sample URL. Require
    /// language inclusion before expanding middleware onto it.
    pub fn coversPathPattern(&self, path: &str) -> bool {
        RoutePattern::compile(path).is_ok_and(|target| {
            self.pattern
                .coversWithSensitivity(&target, self.prefix, self.caseSensitive)
        })
    }
    pub fn matches(&self, req: &HttpRequest) -> Result<bool, String> {
        self.matchesMethod(req, false)
    }
    /// CSRF exclusions deliberately use exact, case-sensitive matching even
    /// when ordinary route/middleware matching is lenient.
    pub(crate) fn matchesSecurityExclusion(
        &self,
        path: &str,
        method: &str,
        max_param_length: Option<usize>,
    ) -> bool {
        (isRequestMethodAll(self.info.method.as_deref())
            || self.info.method.as_deref() == Some(method))
            && matchesExcludedPath(
                &toExcludedPathMatcher(&self.pattern, max_param_length),
                path,
                true,
                false,
            )
    }
    /// A mounted handler sees a relative URL. next() still captures the
    /// original request, including the mount point and query.
    pub(crate) fn mountedRequest(
        &self,
        request: &HttpRequest,
    ) -> Result<Option<HttpRequest>, String> {
        Ok(self.mountView(request)?.map(|view| {
            let mut mounted = request.clone();
            mounted.path = view.path;
            mounted.params = view.params;
            mounted
        }))
    }
    pub(super) fn mountView(
        &self,
        request: &HttpRequest,
    ) -> Result<Option<nest_common::contracts::http::RequestMount>, String> {
        let path = pathname(&request.path, self.matching);
        let query = &request.path[path.len()..];
        let (end, params) = if self.prefix {
            if !self.matchesMount(request)? {
                return Ok(None);
            }
            (self.info.path.trim_end_matches('/').len(), None)
        } else {
            // A parameterized mount consumes complete segments. Bound the
            // search by the number of segments in the pattern for plain params.
            let mut found = None;
            let wildcard = self.info.path.contains('*') || self.info.path.contains('{');
            let segments = self.info.path.matches('/').count();
            for (index, end) in path
                .match_indices('/')
                .skip(1)
                .map(|(i, _)| i)
                .chain(std::iter::once(path.len()))
                .enumerate()
            {
                if !wildcard && index >= segments {
                    break;
                }
                if let Some(params) = self.pattern.matchesWithOptions(
                    &path[..end],
                    self.caseSensitive,
                    false,
                    self.pathOptions.maxParamLength,
                )? {
                    found = Some((end, Some(params)));
                    if !wildcard {
                        break;
                    }
                }
            }
            let Some(found) = found else {
                return Ok(None);
            };
            found
        };
        let rest = path.get(end..).unwrap_or_default();
        let path = if rest.starts_with('/') {
            format!("{rest}{query}")
        } else {
            format!("/{rest}{query}")
        };
        Ok(Some(nest_common::contracts::http::RequestMount {
            path,
            params: params.unwrap_or_default(),
        }))
    }
    pub(super) fn coversStaticMount(&self, path: &str) -> bool {
        // Only compare exact patterns, even for bare-string subtree mounts.
        self.pattern
            .matchesWithOptions(path, true, true, None)
            .is_ok_and(|m| m.is_some())
    }
    pub fn matchesMount(&self, req: &HttpRequest) -> Result<bool, String> {
        self.matchesMethod(req, true)
    }
    fn matchesMethod(&self, req: &HttpRequest, getCoversHead: bool) -> Result<bool, String> {
        let method = self.info.method.as_deref();
        let matchesMethod = isRequestMethodAll(method)
            || method == Some(req.method.as_str())
            || (getCoversHead && req.method == "HEAD" && method == Some("GET"));
        if !matchesMethod {
            return Ok(false);
        }
        let path = routePath(&req.path, self.matching);
        if self
            .pattern
            .matchesWithOptions(
                path,
                self.caseSensitive,
                self.pathOptions.ignoreTrailingSlash,
                self.pathOptions.maxParamLength,
            )?
            .is_some()
        {
            return Ok(true);
        }
        if self.info.method.is_none() && !self.prefix && !self.info.path.contains('*') {
            // Bare parameterized paths use segment boundaries like use().
            // Explicit ALL and exclusions remain anchored to the entire URL.
            return Ok(self.mountView(req)?.is_some());
        }
        if self.prefix {
            return Ok(self.pattern.matchesStaticPrefix(path, self.caseSensitive));
        }
        Ok(false)
    }
}
pub fn compileExcludedPath(mut info: RouteInfo) -> Result<CompiledRoute, String> {
    if info.method.is_none() {
        info.method = Some("ALL".into());
    }
    info.path =
        crate::router::legacy_route_converter::LegacyRouteConverter::tryConvert(&info.path, false);
    if info.path.len() > 1 {
        info.path = stripEndSlashes(&info.path).to_owned();
    }
    if !info.path.starts_with('/') && !info.path.starts_with("{/") {
        info.path.insert(0, '/');
    }
    CompiledRoute::new(info)
}
pub fn mapToExcludeRoute(routes: Vec<RouteInfo>) -> Result<Vec<CompiledRoute>, String> {
    // Nest's standalone helper is insensitive. The builder always supplies
    // adapter options and CSRF uses its own strict comparison.
    routes
        .into_iter()
        .map(|route| compileExcludedPath(route).map(|r| r.withCaseSensitivity(false)))
        .collect()
}
pub fn isMiddlewareRouteExcluded(
    exclude: &[CompiledRoute],
    req: &HttpRequest,
) -> Result<bool, String> {
    Ok(isMiddlewareRouteExcludedWithVersion(exclude, req, None))
}
pub fn isMiddlewareRouteExcludedWithVersion(
    exclude: &[CompiledRoute],
    req: &HttpRequest,
    versioning: Option<&VersioningOptions>,
) -> bool {
    isMiddlewareRouteExcludedForRoutes(exclude, req, versioning, &[])
}
fn pathname(path: &str, options: crate::adapters::HttpRouteMatchingOptions) -> &str {
    path.split(|c| c == '?' || (options.useSemicolonDelimiter && c == ';'))
        .next()
        .unwrap_or(path)
}
pub(crate) fn routePath(path: &str, options: crate::adapters::HttpRouteMatchingOptions) -> &str {
    let path = pathname(path, options);
    if options.removesTrailingSlash && path.len() > 1 {
        path.strip_suffix('/').unwrap_or(path)
    } else {
        path
    }
}
fn servesTrailingSlashByAnyRoute(route: &CompiledRoute) -> bool {
    route.pathOptions.ignoreTrailingSlash && !route.matching.removesTrailingSlash
}
pub(crate) fn isMiddlewareRouteExcludedForRoutes(
    exclude: &[CompiledRoute],
    req: &HttpRequest,
    versioning: Option<&VersioningOptions>,
    served: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
) -> bool {
    let Some(first) = exclude.first() else {
        return false;
    };
    let pathname = pathname(&req.path, first.matching);
    if !first.rawTarget && !isSafeExclusionPath(pathname) {
        return false;
    }
    isMiddlewareRouteExcludedRaw(exclude, req, versioning, served)
}
/// For adapters that route the original target without decoding delimiters.
/// Native dispatch and CSRF keep their stricter canonicalization checks.
pub fn isMiddlewareRouteExcludedRaw(
    exclude: &[CompiledRoute],
    req: &HttpRequest,
    versioning: Option<&VersioningOptions>,
    served: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
) -> bool {
    let Some(first) = exclude.first() else {
        return false;
    };
    let pathname = pathname(&req.path, first.matching);
    if !req.path.starts_with('/')
        || req.path.contains('#')
        || pathname.contains(['\r', '\n', '\u{2028}', '\u{2029}'])
    {
        return false;
    }
    if pathname.contains('%') {
        let lower = pathname.to_ascii_lowercase();
        if ["%0a", "%0d", "%e2%80%a8", "%e2%80%a9"]
            .iter()
            .any(|s| lower.contains(s))
        {
            return false;
        }
    }
    let mut versionMatches = createRequestedVersionMatcher(req, versioning);
    let method_matches = |method: Option<&str>| {
        isRequestMethodAll(method)
            || method == Some(req.method.as_str())
            || (req.method == "HEAD" && method == Some("GET"))
    };
    let mut excluded = |path: &str, exact: bool| {
        exclude.iter().any(|route| {
            method_matches(route.info.method.as_deref())
                && matchesExcludedPath(
                    &toExcludedPathMatcher(&route.pattern, route.pathOptions.maxParamLength),
                    path,
                    route.caseSensitive,
                    !exact && route.pathOptions.ignoreTrailingSlash,
                )
                && versionMatches(&route.info.version)
        })
    };
    if !excluded(pathname, false) {
        return false;
    }
    if !first.pathOptions.ignoreTrailingSlash || pathname.len() <= 1 || !pathname.ends_with('/') {
        return true;
    }
    let stripped = stripEndSlashes(pathname);
    if !excluded(stripped, false) {
        return false;
    }
    // A slash-only alternative may win before the route that also serves
    // the shorter path. Require an explicit match for that alternative.
    if !servesTrailingSlashByAnyRoute(first) {
        return true;
    }
    let another = served.iter().any(|route| {
        if !method_matches(Some(route.method.as_str())) || isStaticPath(&route.path) {
            return false;
        }
        let sensitive = first.matching.caseSensitive
            || (first.matching.caseSensitiveParamSuffix && route.pattern.hasCasedTextAfterParam());
        let matcher = toExcludedPathMatcher(&route.pattern, None);
        matchesExcludedPath(&matcher, pathname, sensitive, true)
            && !matchesExcludedPath(&matcher, stripped, sensitive, true)
    });
    !another || excluded(pathname, true)
}
