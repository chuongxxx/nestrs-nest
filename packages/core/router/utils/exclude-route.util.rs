use crate::{
    application_config::ExcludeRouteMetadata, router::route_conflict_detector::RoutePattern,
};
pub fn isRequestMethodAll(method: Option<&str>) -> bool {
    method.is_none_or(|s| s.eq_ignore_ascii_case("ALL") || s == "-1")
}
/// Captures are counted before storing them by name. Optional groups that
/// did not participate and wildcard captures never enter this accumulator.
#[derive(Default)]
pub(crate) struct ParamLength {
    segment_end: Option<usize>,
    length: usize,
}
impl ParamLength {
    pub(crate) fn exceedsMaxParamLength(
        &mut self, path: &str, start: usize, end: usize, decoded: &str, limit: usize,
    ) -> bool {
        if self.segment_end.is_none_or(|last| start > last) {
            self.segment_end = Some(path[end..].find('/').map_or(path.len(), |i| end + i));
            self.length = 0;
        }
        self.length = self.length.saturating_add(decoded.encode_utf16().count());
        self.length > limit
    }
}

pub struct ExcludedPathMatcher<'a> {
    pattern: &'a RoutePattern,
    max_param_length: Option<usize>,
}
pub fn toExcludedPathMatcher(
    pattern: &RoutePattern, max_param_length: Option<usize>,
) -> ExcludedPathMatcher<'_> {
    ExcludedPathMatcher { pattern, max_param_length }
}
pub fn matchesExcludedPath(
    matcher: &ExcludedPathMatcher<'_>, path: &str, case_sensitive: bool, optional_slash: bool,
) -> bool {
    matcher.pattern.matchesExclusion(path, case_sensitive, optional_slash, matcher.max_param_length)
        .unwrap_or(false)
}
pub fn isRouteExcluded(routes: &[ExcludeRouteMetadata], path: &str, method: &str) -> bool {
    routes.iter().any(|r| {
        (isRequestMethodAll(r.method.as_deref())
            || r.method
                .as_deref()
                .is_some_and(|m| m.eq_ignore_ascii_case(method)))
            && RoutePattern::compile(if r.path.len() > 1 { r.path.trim_end_matches('/') } else { &r.path })
                .is_ok_and(|p| matchesExcludedPath(&toExcludedPathMatcher(&p, None), path, false, true))
    })
}

/// Excluding an entire declared route is safe only if its complete path
/// language is covered. A literal exclusion must not remove the prefix from
/// every possible value of a parameter. Runtime URLs use isRouteExcluded.
pub fn isRoutePatternExcluded(
    routes: &[ExcludeRouteMetadata],
    pattern: &str,
    method: &str,
) -> bool {
    let Ok(target) = RoutePattern::compile(pattern) else {
        return false;
    };
    let sources = routes
        .iter()
        .filter(|r| {
            isRequestMethodAll(r.method.as_deref())
                || r.method
                    .as_deref()
                    .is_some_and(|m| m.eq_ignore_ascii_case(method))
        })
        .filter_map(|r| RoutePattern::compile(&r.path).ok())
        .take(257)
        .collect::<Vec<_>>();
    RoutePattern::coveredByAny(&target, &sources)
}
