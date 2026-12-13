use super::{http::HttpRequest, route_conflict_kind::RouteConflictKind};
use std::sync::Arc;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExcludeRouteMetadata {
    pub path: String,
    pub method: Option<String>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GlobalPrefixOptions {
    pub exclude: Vec<ExcludeRouteMetadata>,
}
type VersionExtractorFn = dyn Fn(&HttpRequest) -> Vec<String> + Send + Sync;
/// Immutable custom extractor shared across request workers. Identity is the
/// closure allocation, not its captured values or source code.
#[derive(Clone)]
pub struct CustomVersionExtractor(Arc<VersionExtractorFn>);
impl CustomVersionExtractor {
    pub fn new(extractor: impl Fn(&HttpRequest) -> Vec<String> + Send + Sync + 'static) -> Self {
        Self(Arc::new(extractor))
    }
    pub fn extract(&self, request: &HttpRequest) -> Vec<String> {
        // Preserve the extractor's order and multiplicity. A matcher may
        // cache the result per request, but it must not rewrite it.
        (self.0)(request)
    }
}
impl std::fmt::Debug for CustomVersionExtractor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomVersionExtractor")
            .finish_non_exhaustive()
    }
}
impl PartialEq for CustomVersionExtractor {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for CustomVersionExtractor {}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersioningType {
    Uri,
    Header(String),
    MediaType(String),
    /// Legacy unsupported marker; prefer CustomExtractor with a callback.
    Custom,
    CustomExtractor(CustomVersionExtractor),
    /// None prefix disables the default `v` prefix.
    UriPrefix(Option<String>),
}
impl VersioningType {
    pub fn is_uri(&self) -> bool {
        matches!(self, Self::Uri | Self::UriPrefix(_))
    }
    pub fn custom(extractor: impl Fn(&HttpRequest) -> Vec<String> + Send + Sync + 'static) -> Self {
        Self::CustomExtractor(CustomVersionExtractor::new(extractor))
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersioningOptions {
    pub strategy: VersioningType,
    pub defaultVersion: Vec<String>,
}
impl Default for VersioningOptions {
    fn default() -> Self {
        Self { strategy: VersioningType::Uri, defaultVersion: Vec::new() }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteConflictPolicyLevel {
    Off,
    Warn,
    Error,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteConflictPolicy {
    Ignore,
    Warn,
    Error,
    /// Independent rules, with absent kinds disabled as in NestJS.
    PerKind {
        duplicate: Option<RouteConflictPolicyLevel>,
        shadow: Option<RouteConflictPolicyLevel>,
    },
}
impl RouteConflictPolicy {
    pub fn level(self, kind: RouteConflictKind) -> RouteConflictPolicyLevel {
        match self {
            Self::Ignore => RouteConflictPolicyLevel::Off,
            Self::Warn => RouteConflictPolicyLevel::Warn,
            Self::Error => RouteConflictPolicyLevel::Error,
            Self::PerKind { duplicate, shadow } => match kind {
                RouteConflictKind::Duplicate => duplicate,
                RouteConflictKind::Shadow => shadow,
            }
            .unwrap_or(RouteConflictPolicyLevel::Off),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteResolutionStrategy {
    DeclarationOrder,
    Specificity,
}
