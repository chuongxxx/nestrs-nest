use crate::{
    injector::instance_wrapper::InjectionToken,
    router::interfaces::routes_interface::{RouteTreeChild, RouteTreeEntry, RouteTreeNode},
};

/// Mirrors the upstream module-path normalization, including an optional
/// leading delimiter. Unlike upstream, the typed route tree is not mutated.
fn normalize_mount(path: &str) -> String {
    let path = path.trim_end_matches('/');
    let mut result = String::new();
    if !path.starts_with('/') && !path.starts_with("{/") {
        result.push('/');
    }
    for ch in path.chars() {
        if ch != '/' || !result.ends_with('/') {
            result.push(ch);
        }
    }
    if result.is_empty() {
        result.push('/');
    }
    result
}

/// Preserve the original typed API; every old child is an explicit route.
pub fn flattenRoutePaths(routes: &[RouteTreeEntry]) -> Vec<(InjectionToken, String)> {
    flattenNestedRoutePaths(&routes.iter().map(RouteTreeNode::from).collect::<Vec<_>>())
}

/// Native counterpart for upstream's mixed RouteTree | Type children.
/// Emit the parent, all bare children in their declaration order, then recurse
/// into explicit child routes in declaration order. Input is never mutated.
pub fn flattenNestedRoutePaths(routes: &[RouteTreeNode]) -> Vec<(InjectionToken, String)> {
    fn visit(route: &RouteTreeNode, prefix: Option<&str>, out: &mut Vec<(InjectionToken, String)>) {
        let path = match prefix {
            None => route.path.clone(),
            Some(parent) => normalize_mount(&format!("{}{}", normalize_mount(parent), normalize_mount(&route.path))),
        };
        if let Some(module) = &route.module && !path.is_empty() {
            out.push((module.clone(), path.clone()));
        }
        for child in &route.children {
            if let RouteTreeChild::Module(module) = child {
                out.push((module.clone(), path.clone()));
            }
        }
        for child in &route.children {
            if let RouteTreeChild::Route(route) = child {
                visit(route, Some(&path), out);
            }
        }
    }
    let mut result = vec![];
    for route in routes {
        visit(route, None, &mut result);
    }
    result
}
