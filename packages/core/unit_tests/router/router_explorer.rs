//! Port of the host-matching subset of upstream router-explorer.spec.ts.
use crate::{
    adapters::{HttpRequest, HttpValue, MemoryHttpAdapter},
    application_config::ApplicationConfig,
    router::{
        interfaces::resolved_route_interface::ResolvedRoute,
        router_execution_context::HandlerMetadata, router_explorer::RouterExplorer,
        routes_resolver::RoutesResolver,
    },
};
use std::sync::Arc;
fn route(host: &str) -> ResolvedRoute {
    let mut route = ResolvedRoute::new(
        "GET",
        "/host",
        HandlerMetadata::new(
            "host",
            Arc::new(|_, _, _, _| {
                Box::pin(async { Ok(Arc::new(()) as crate::injector::instance_wrapper::Instance) })
            }),
        ),
    )
    .unwrap();
    route.host = Some(host.to_owned());
    route
}
#[test]
fn host_parameters_optional_group_and_case() {
    for (pattern, host, region) in [
        (":tenant.example.com", "ACME.Example.COM", None),
        ("{www.}:tenant.example.com", "www.acme.example.com", None),
        ("{www.}:tenant.example.com", "acme.example.com", None),
        (
            "{:region.}:tenant.example.com",
            "eu.acme.example.com",
            Some("eu"),
        ),
        ("{:region.}:tenant.example.com", "acme.example.com", None),
    ] {
        let matches = RouterExplorer::matchHost(&route(pattern), Some(host))
            .unwrap()
            .unwrap();
        assert_eq!(
            matches.get("tenant"),
            Some(&HttpValue::from(if host.starts_with("ACME") {
                "ACME"
            } else {
                "acme"
            }))
        );
        assert_eq!(matches.get("region").cloned(), region.map(HttpValue::from));
    }
    assert!(
        RouterExplorer::matchHost(&route(":tenant.example.com"), Some("example.org"))
            .unwrap()
            .is_none()
    );
}
#[test]
fn nonmatching_host_does_not_publish_stale_captures() {
    let resolver = RoutesResolver::new(
        Arc::new(ApplicationConfig::default()),
        Arc::new(MemoryHttpAdapter),
    );
    resolver
        .resolve(vec![route(":tenant.example.com")])
        .unwrap();
    let mut request = HttpRequest::new("GET", "/host");
    request.setHeader("host", "acme.example.com:8080");
    assert!(resolver.resolveRoute(&mut request).unwrap().is_some());
    assert_eq!(request.hosts.get("tenant"), Some(&HttpValue::from("acme")));
    request.setHeader("host", "example.org");
    assert!(resolver.resolveRoute(&mut request).unwrap().is_none());
    assert!(request.hosts.is_empty());
}

#[test]
fn host_set_conflicts_follow_upstream() {
    use crate::router::{
        interfaces::resolved_route_interface::HostMatcher,
        route_conflict_detector::RouteConflictDetector as D,
    };
    use serde_json::Value;
    fn build(v: &Value) -> ResolvedRoute {
        let mut r = route("");
        r.host = None;
        match v {
            Value::Null => r,
            Value::String(s) => route(s),
            Value::Array(a) => r
                .withHosts(a.iter().map(|v| v.as_str().unwrap().to_owned()))
                .unwrap(),
            _ => r.withHostMatcher(
                HostMatcher::regex(v["re"].as_str().unwrap(), v["flags"].as_str().unwrap())
                    .unwrap(),
            ),
        }
    }
    let rows: Vec<(Value, Value, Option<String>)> =
        serde_json::from_str(include_str!("host-set-v12.6.3.json")).unwrap();
    assert_eq!(rows.len(), 225);
    for (a, b, expected) in rows {
        let routes = [build(&a), build(&b)];
        let conflicts = D::detect(&routes, None, true);
        assert_eq!(
            conflicts
                .first()
                .map(|c| format!("{:?}", c.kind).to_lowercase()),
            expected,
            "{a} {b}"
        );
    }
    let r = route("")
        .withHosts(["a.test".into(), ":tenant.test".into()])
        .unwrap();
    assert!(
        RouterExplorer::matchHost(&r, Some("a.test"))
            .unwrap()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        RouterExplorer::matchHost(&r, Some("b.test"))
            .unwrap()
            .unwrap()["tenant"],
        HttpValue::from("b")
    );
    let re = HostMatcher::regex(r"^(?!admin)(?<tenant>\w+)\.\1$", "iy").unwrap();
    assert!(re.matches("admin.admin").unwrap().is_none());
    assert_eq!(
        re.matches("A.a").unwrap().unwrap()["tenant"],
        HttpValue::from("A")
    );
    let c = D::detect(
        &[
            r.clone().withControllerName("First"),
            r.withControllerName("Other"),
        ],
        None,
        true,
    );
    assert!(c[0].path.contains("First#host") && c[0].path.contains("Other#host"));
}

#[test]
fn prototype_routes_use_live_metadata_and_skip_shadowed_methods() {
    use crate::metadata_scanner::{PropertyDescriptor, PropertyKind, Prototype};
    use crate::router::{
        interfaces::route_path_metadata_interface::RoutePathMetadata,
        paths_explorer::RouteDefinition,
    };
    let prop = |name: &str, kind| PropertyDescriptor {
        name: name.to_string(),
        kind,
    };
    let parent = Arc::new(Prototype {
        parent: None,
        properties: vec![
            prop("list", PropertyKind::Method),
            prop("hidden", PropertyKind::Method),
        ],
    });
    let child = Arc::new(Prototype {
        parent: Some(parent),
        properties: vec![
            prop("hidden", PropertyKind::Getter),
            prop("detail", PropertyKind::Method),
        ],
    });
    let method = |name: &str| RouteDefinition {
        path: vec![name.into()],
        methodName: name.into(),
        requestMethod: "GET".into(),
        targetCallback: (*route("").handler).clone(),
        version: None,
        filters: vec![],
    };
    let mut methods = [method("list"), method("detail"), method("hidden")];
    let explorer = RouterExplorer::new(Arc::new(ApplicationConfig::default()));
    for path in ["old", "new"] {
        methods[0].path = vec![path.into()];
        let entries = explorer
            .explorePrototype(&child, &methods, &RoutePathMetadata::default())
            .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].path, "/detail");
        assert_eq!(entries[1].path, format!("/{path}"));
    }
}

#[test]
fn mixed_host_lists_compare_as_sets_but_capture_in_declaration_order() {
    use crate::router::{
        interfaces::{
            resolved_route_interface::HostMatcher as H, route_conflict_interface::RouteConflictKind,
        },
        route_conflict_detector::RouteConflictDetector as D,
    };
    let a = H::pattern("api.test").unwrap();
    let b = H::regex(r"^(?<region>api|eu)\.test$", "i").unwrap();
    let first = route("").withHostMatcher(H::any([a.clone(), b.clone()]));
    let other = route("").withHostMatcher(H::any([b.clone(), a, b]));
    assert!(
        RouterExplorer::matchHost(&first, Some("api.test"))
            .unwrap()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        RouterExplorer::matchHost(&other, Some("api.test"))
            .unwrap()
            .unwrap()["region"],
        HttpValue::from("api")
    );
    assert_eq!(
        D::detect(&[first.clone(), other], None, true)[0].kind,
        RouteConflictKind::Duplicate
    );
    assert!(D::detect(&[first, route("other.test")], None, true).is_empty());
}
