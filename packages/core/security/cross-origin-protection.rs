use crate::{
    adapters::{AbstractHttpAdapter, HttpRequest, HttpSecurityRouteMatchingOptions},
    exceptions::base_exception_filter::HttpError,
};
use std::collections::HashSet;
#[derive(Clone, Debug, Default)]
pub struct CrossOriginRequestInfo {
    pub method: String,
    pub secFetchSite: Option<String>,
    pub origin: Option<String>,
    pub host: Option<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossOriginAllowedReason {
    SafeMethod,
    SameOrigin,
    OriginMatchesHost,
    NoBrowserHeaders,
    TrustedOrigin,
    Excluded,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossOriginDeniedReason {
    CrossOriginSecFetchSite,
    CrossOriginOriginHeader,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossOriginDecision {
    Allowed(CrossOriginAllowedReason),
    Denied(CrossOriginDeniedReason),
}
#[derive(Default)]
pub struct CrossOriginExemptions<'a> {
    pub trustedOrigins: Option<&'a HashSet<String>>,
    pub isExcluded: Option<&'a dyn Fn() -> bool>,
}
pub fn evaluateCrossOriginRequest(
    request: &CrossOriginRequestInfo,
    exemptions: CrossOriginExemptions<'_>,
) -> CrossOriginDecision {
    use CrossOriginAllowedReason::*;
    use CrossOriginDecision::*;
    use CrossOriginDeniedReason::*;
    if matches!(request.method.as_str(), "GET" | "HEAD" | "OPTIONS") {
        return Allowed(SafeMethod);
    }
    if let Some(site) = request.secFetchSite.as_deref().filter(|s| !s.is_empty()) {
        if ["same-origin", "none"].contains(&site) {
            return Allowed(SameOrigin);
        }
        return exemptOr(request, exemptions, CrossOriginSecFetchSite);
    }
    let Some(origin) = request.origin.as_deref().filter(|s| !s.is_empty()) else {
        return Allowed(NoBrowserHeaders);
    };
    if request
        .host
        .as_deref()
        .is_some_and(|host| originMatchesHost(origin, host))
    {
        return Allowed(OriginMatchesHost);
    }
    exemptOr(request, exemptions, CrossOriginOriginHeader)
}
fn exemptOr(
    req: &CrossOriginRequestInfo,
    exemptions: CrossOriginExemptions<'_>,
    reason: CrossOriginDeniedReason,
) -> CrossOriginDecision {
    if exemptions.isExcluded.is_some_and(|f| f()) {
        return CrossOriginDecision::Allowed(CrossOriginAllowedReason::Excluded);
    }
    // Only configured origins are canonicalized. Compare the browser header verbatim.
    if let Some(origin) = req.origin.as_deref()
        && exemptions.trustedOrigins.is_some_and(|s| s.contains(origin))
    {
        return CrossOriginDecision::Allowed(CrossOriginAllowedReason::TrustedOrigin);
    }
    CrossOriginDecision::Denied(reason)
}
/// Parse browser origins with WHATWG host normalization (IDNA, IPv6 and default ports).
/// Validate the original spelling before parsing: URL parsers can erase paths.
pub fn normalizeTrustedOrigin(origin: &str) -> Result<String, String> {
    normalize_origin(origin, false)
}

fn normalize_origin(origin: &str, strict: bool) -> Result<String, String> {
    let fail = |reason: &str| format!("Invalid trusted origin \"{origin}\": {reason}.");
    if origin.is_empty() {
        return Err(fail("expected a non-empty string"));
    }
    let invalid = || fail("expected \"scheme://host[:port]\", without a path, query string or fragment");
    let (scheme, authority) = origin.split_once("://").ok_or_else(invalid)?;
    if !scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        || !scheme.bytes().all(|b| b.is_ascii_alphanumeric() || b"+.-".contains(&b))
        || authority.is_empty() || authority.contains(['/', '?', '#', '\\'])
        || (strict && authority.chars().any(char::is_whitespace)) {
        return Err(invalid());
    }
    let parsed = url::Url::parse(origin).map_err(|_| fail("expected \"scheme://host[:port]\""))?;
    let host = parsed.host_str().filter(|s| !s.is_empty()).ok_or_else(|| fail("a host is required"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() || (strict && authority.contains('@')) {
        return Err(fail("credentials are not allowed"));
    }
    if host.contains('*') {
        return Err(fail("wildcards are not supported, list each origin"));
    }
    if strict && (host.ends_with("..") || host.contains(',')) {
        return Err(fail("invalid host"));
    }
    Ok(format!("{}://{}", parsed.scheme(), &parsed[url::Position::BeforeHost..url::Position::AfterPort]))
}
fn originMatchesHost(origin: &str, host: &str) -> bool {
    let Ok(normalized) = normalize_origin(origin, true) else { return false };
    let Some((scheme, authority)) = normalized.split_once("://") else { return false };
    if authority.eq_ignore_ascii_case(host) {
        return true;
    }
    let port = match scheme {
        "http" => ":80",
        "https" => ":443",
        _ => return false,
    };
    host.strip_suffix(port).is_some_and(|name| {
        name.eq_ignore_ascii_case(authority)
            && (authority.ends_with(']') || !authority.contains(':'))
    })
}
pub use nest_common::contracts::csrf_options::{CsrfProtectionOptions, ExcludePredicate};
#[derive(Clone)]
pub struct CrossOriginProtection {
    trustedOrigins: HashSet<String>,
    excludePredicate: Option<ExcludePredicate>,
    excludedRoutes: Vec<crate::middleware::utils::CompiledRoute>,
}
impl CrossOriginProtection {
    /// Adapt a dynamically typed configuration callback while keeping the
    /// normal Rust predicate strictly boolean. Only literal true exempts a request.
    pub fn checkedExclude(
        predicate: impl Fn(&HttpRequest) -> serde_json::Value + Send + Sync + 'static,
    ) -> ExcludePredicate {
        let warned = std::sync::atomic::AtomicBool::new(false);
        std::sync::Arc::new(move |request| match predicate(request) {
            serde_json::Value::Bool(excluded) => excluded,
            serde_json::Value::Null => false,
            _ => {
                Self::onNonBooleanExcludeResult(&warned);
                false
            }
        })
    }
    fn onNonBooleanExcludeResult(warned: &std::sync::atomic::AtomicBool) {
        if !warned.swap(true, std::sync::atomic::Ordering::Relaxed) {
            nest_common::Logger::new("CrossOriginProtection").warn(
                "The exclude predicate of enableCsrfProtection() must return a boolean. Protection remains enabled."
            );
        }
    }
    pub fn new(options: CsrfProtectionOptions) -> Result<Self, String> {
        Self::from_options(options, normalizeTrustedOrigin)
    }
    pub fn strict(options: CsrfProtectionOptions) -> Result<Self, String> {
        Self::from_options(options, |value| normalize_origin(value, true))
    }
    fn from_options(
        options: CsrfProtectionOptions,
        normalize: fn(&str) -> Result<String, String>,
    ) -> Result<Self, String> {
        let trustedOrigins = options
            .trustedOrigins
            .iter()
            .map(|s| normalize(s))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            trustedOrigins,
            excludePredicate: options.exclude,
            excludedRoutes: vec![],
        })
    }
    /// Compile concrete served-path exclusions; callback and list are mutually exclusive.
    pub fn resolveExclusions(
        mut self,
        routes: Vec<crate::middleware::routes_mapper::RouteInfo>,
    ) -> Result<Self, String> {
        if self.excludePredicate.is_some() && !routes.is_empty() {
            return Err("CSRF exclusion predicate and route list are mutually exclusive".into());
        }
        for route in &routes {
            if let Some(method) = route.method.as_deref()
                && !crate::router::utils::isRequestMethodAll(Some(method))
                && !crate::helpers::router_method_factory::REQUEST_METHOD_MAP
                    .iter().any(|name| name.to_ascii_uppercase() == method)
            {
                return Err(format!("invalid CSRF exclusion method {method:?}"));
            }
        }
        self.excludedRoutes = crate::middleware::utils::mapToExcludeRoute(routes)?;
        Ok(self)
    }
    fn readHeader(request: &HttpRequest, name: &str) -> Option<String> {
        let mut values = request
            .headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
            .flat_map(|(_, values)| values.iter())
            .peekable();
        values.peek()?;
        Some(values.map(String::as_str).collect::<Vec<_>>().join(", "))
    }
    fn isExcluded(
        &self,
        request: &HttpRequest,
        method: &str,
        path: &str,
        versioning: Option<&crate::application_config::VersioningOptions>,
        matching: HttpSecurityRouteMatchingOptions,
    ) -> bool {
        use crate::middleware::utils::{
            createRequestedVersionMatcher, isSafeExclusionPath, stripEndSlashes,
        };
        if let Some(predicate) = &self.excludePredicate {
            return predicate(request);
        }
        if self.excludedRoutes.is_empty() || !isSafeExclusionPath(path) {
            return false;
        }
        let pathname = path.split('?').next().unwrap_or(path);
        let mut versionMatches = createRequestedVersionMatcher(request, versioning);
        let mut excluded = |path: &str| {
            self.excludedRoutes.iter().any(|route| {
                (versioning.is_some() || route.routeInfo().version.is_none())
                    && route.matchesSecurityExclusion(path, method, matching.maxParamLength)
                    && versionMatches(&route.routeInfo().version)
            })
        };
        // A router can normalize /x/ to /x; require both paths to be covered
        // to avoid a wildcard exemption reaching an unrelated endpoint.
        excluded(pathname)
            && (!matching.ignoreTrailingSlash
                || pathname.len() <= 1
                || !pathname.ends_with('/')
                || excluded(stripEndSlashes(pathname)))
    }
    pub fn check(&self, request: &HttpRequest) -> Option<HttpError> {
        self.checkWithVersioning(request, None)
    }
    pub fn checkWithVersioning(
        &self,
        request: &HttpRequest,
        versioning: Option<&crate::application_config::VersioningOptions>,
    ) -> Option<HttpError> {
        self.checkRequest(
            request,
            &request.method,
            &request.path,
            versioning,
            Default::default(),
        )
    }
    pub fn checkForAdapter(
        &self,
        adapter: &dyn AbstractHttpAdapter,
        request: &HttpRequest,
        versioning: Option<&crate::application_config::VersioningOptions>,
    ) -> Option<HttpError> {
        let method = adapter.getRequestMethod(request);
        let path = adapter.getRequestUrl(request);
        self.checkRequest(
            request,
            &method,
            &path,
            versioning,
            adapter.getSecurityRouteMatchingOptions(),
        )
    }
    fn checkRequest(
        &self,
        request: &HttpRequest,
        method: &str,
        path: &str,
        versioning: Option<&crate::application_config::VersioningOptions>,
        matching: HttpSecurityRouteMatchingOptions,
    ) -> Option<HttpError> {
        let read = |name: &str| Self::readHeader(request, name);
        let info = CrossOriginRequestInfo {
            method: method.to_owned(),
            secFetchSite: read("sec-fetch-site"),
            origin: read("origin"),
            host: read(":authority").or_else(|| read("host")),
        };
        let exclude = || self.isExcluded(request, method, path, versioning, matching);
        match evaluateCrossOriginRequest(
            &info,
            CrossOriginExemptions {
                trustedOrigins: Some(&self.trustedOrigins),
                isExcluded: Some(&exclude),
            },
        ) {
            CrossOriginDecision::Allowed(_) => None,
            CrossOriginDecision::Denied(reason) => Some(HttpError::new(
                403,
                match reason {
                    CrossOriginDeniedReason::CrossOriginSecFetchSite => {
                        "Cross-origin request detected from Sec-Fetch-Site header"
                    }
                    CrossOriginDeniedReason::CrossOriginOriginHeader => {
                        "Cross-origin request detected, and/or browser is out of date: Sec-Fetch-Site is missing, and Origin does not match Host"
                    }
                },
            )),
        }
    }
}

#[cfg(test)]
#[path = "../unit_tests/security/upstream_exclusion_contracts.rs"]
mod upstream_exclusion_contracts;
