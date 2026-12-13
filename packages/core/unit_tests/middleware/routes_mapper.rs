use crate::{
    application_config::{VersioningOptions, VersioningType},
    middleware::{RouteInfo, routes_mapper::RoutesMapper},
    router::{paths_explorer::RouteDefinition, router_execution_context::HandlerMetadata},
};
use std::sync::Arc;
fn method(path: &str, version: Option<Vec<Option<String>>>) -> RouteDefinition {
    RouteDefinition {
        path: vec![path.into()],
        requestMethod: "GET".into(),
        methodName: "handler".into(),
        version,
        targetCallback: HandlerMetadata::new(
            "handler",
            Arc::new(|_, _, _, _| {
                Box::pin(async { Ok(Arc::new(()) as crate::injector::instance_wrapper::Instance) })
            }),
        ),
        filters: vec![],
    }
}
#[test]
fn mapping_preserves_controller_module_paths_and_neutral_version() {
    let options = VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["2".into()],
    };
    let routes = RoutesMapper.getRouteInfoFromController(
        &[method("/a", None), method("/b", Some(vec![None]))],
        &["/cats".into()],
        &["/m1".into(), "/m2".into(), "/m1".into()],
        None,
        Some(&options),
    );
    assert_eq!(
        routes,
        vec![
            RouteInfo::new("/m1/cats/a", Some("GET")).withVersion(vec![Some("2".into())]),
            RouteInfo::new("/m1/cats/b", Some("GET")).withVersion(vec![None]),
            RouteInfo::new("/m2/cats/a", Some("GET")).withVersion(vec![Some("2".into())]),
            RouteInfo::new("/m2/cats/b", Some("GET")).withVersion(vec![None])
        ]
    );
}

#[test]
fn controller_route_matrix_matches_upstream() {
    type Versions = Option<Vec<Option<String>>>;
    type Case = (
        Vec<String>,
        Vec<String>,
        bool,
        Versions,
        Versions,
        Vec<(String, String, Versions)>,
    );
    let cases: Vec<Case> = serde_json::from_str(include_str!("mapper-v12.6.3.json")).unwrap();
    assert_eq!(cases.len(), 108);
    for (i, (controllers, modules, enabled, ctrl, version, expected)) in
        cases.into_iter().enumerate()
    {
        let mut definition = method("/", version);
        definition.path.push("/item/:id".into());
        let actual = RoutesMapper.getRouteInfoFromControllerWithDefault(
            &[definition],
            &controllers,
            &modules,
            ctrl,
            enabled,
            Some(vec![Some("1".into())]),
        );
        assert_eq!(
            actual
                .into_iter()
                .map(|r| (r.path, r.method.unwrap(), r.version))
                .collect::<Vec<_>>(),
            expected,
            "case {i}"
        );
    }
}

#[test]
fn host_aliases_do_not_merge_different_controllers_or_versions() {
    use crate::{
        ApplicationConfig, middleware::MiddlewareBuilder,
        router::interfaces::resolved_route_interface::ResolvedRoute,
    };
    struct A;
    struct B;
    let mut route =
        ResolvedRoute::new("GET", "/api/items/", method("/", None).targetCallback).unwrap();
    Arc::make_mut(&mut route.handler).controller = Some(std::any::TypeId::of::<A>());
    route.rawPath = Some("/items".into());
    route.version = Some(vec![Some("1".into()), None]);
    let mut other = route.clone();
    Arc::make_mut(&mut other.handler).controller = Some(std::any::TypeId::of::<B>());
    let mut alias = route.clone();
    alias.host = Some("second.example".into());
    let builder = MiddlewareBuilder::forApplicationWithRoutes(
        Arc::new(ApplicationConfig::default()),
        &[route, alias, other],
    );
    let served = builder.getServedRoutes();
    assert_eq!(served.len(), 4);
    assert!(served.iter().all(|r| r.path == "/api/items"));
    assert_eq!(
        served
            .iter()
            .map(|r| r.version.clone().unwrap()[0].clone())
            .collect::<Vec<_>>(),
        [Some("1".into()), None, Some("1".into()), None]
    );
}
