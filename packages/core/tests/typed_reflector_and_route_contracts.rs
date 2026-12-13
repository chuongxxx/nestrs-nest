//! Source-level contracts for the typed decorator and native route descriptors.
use nest_core::router::{
    interfaces::route_path_metadata_interface::RoutePathMetadata,
    paths_explorer::{PathsExplorer, RouteDefinition},
    router_execution_context::{HandlerCallback, HandlerMetadata},
    router_explorer::RouterExplorer,
};
use nest_core::{MetadataTarget, MetadataValue, Reflector, TypedReflectableDecorator};
use nest_core::{
    adapters::HttpValue, application_config::ApplicationConfig,
    injector::instance_wrapper::Instance,
};
use std::sync::Arc;

struct First;
struct Second;
struct Missing;

#[test]
fn transformed_decorator_infers_output_and_shares_existing_registry() {
    let r = Reflector::new();
    let first = MetadataTarget::class::<First>();
    let second = MetadataTarget::class::<Second>();
    let missing = MetadataTarget::class::<Missing>();
    let d = Reflector::create_typed_decorator_with_transform(
        Some("length".into()),
        |value: Option<Vec<String>>| value.map(|items| items.len()),
    );
    let _: &TypedReflectableDecorator<Vec<String>, usize> = &d;
    d.apply(
        &r,
        first.clone(),
        Some(vec!["a".into(), "b".into(), "c".into()]),
    )
    .unwrap();
    d.apply(&r, second.clone(), Some(vec![])).unwrap();
    let value: Option<usize> = d.get(&r, &first).unwrap();
    assert_eq!(value, Some(3));
    assert_eq!(r.get("length", &first), Some(MetadataValue::Number(3.0)));
    assert_eq!(
        d.get_all(&r, &[first.clone(), missing.clone(), second.clone()])
            .unwrap(),
        [Some(3), None, Some(0)]
    );
    assert_eq!(
        d.get_all_and_override(&r, &[missing, second.clone(), first.clone()])
            .unwrap(),
        Some(0)
    );
    let merged: Vec<usize> = d.get_all_and_merge(&r, &[first, second]).unwrap();
    assert_eq!(merged, [3, 0]);
}

#[test]
fn typed_decorator_preserves_null_and_marker_and_rejects_invalid_values() {
    let r = Reflector::new();
    let first = MetadataTarget::class::<First>();
    let d = Reflector::create_typed_decorator::<Option<String>>(None);
    d.apply(&r, first.clone(), Some(None)).unwrap();
    assert_eq!(d.get(&r, &first).unwrap(), Some(None));
    assert_eq!(r.get(&d, &first), Some(MetadataValue::Null));
    d.apply(&r, first.clone(), None).unwrap();
    assert_eq!(
        r.get(&d, &first),
        Some(MetadataValue::Object(Default::default()))
    );
    assert!(d.get(&r, &first).is_err());
    let num = Reflector::create_typed_decorator::<u64>(None);
    num.apply(&r, first.clone(), Some(7)).unwrap();
    assert!(num.apply(&r, first.clone(), Some(u64::MAX)).is_err());
    assert_eq!(num.get(&r, &first).unwrap(), Some(7));
    r.set(
        &num.KEY,
        first.clone(),
        MetadataValue::String("wrong type".into()),
    );
    assert!(num.get(&r, &first).is_err());
}

#[test]
fn typed_array_object_and_empty_merges_use_the_same_native_rules() {
    use std::collections::BTreeMap;
    let r = Reflector::new();
    let a = MetadataTarget::class::<First>();
    let b = MetadataTarget::class::<Second>();
    let d = Reflector::create_typed_decorator::<Vec<String>>(None);
    d.apply(&r, a.clone(), Some(vec!["a".into()])).unwrap();
    d.apply(&r, b.clone(), Some(vec!["b".into()])).unwrap();
    let merged: Vec<String> = d.get_all_and_merge(&r, &[a.clone(), b.clone()]).unwrap();
    assert_eq!(merged, ["a", "b"]);
    let empty: Vec<String> = d.get_all_and_merge(&r, &[]).unwrap();
    assert!(empty.is_empty());
    let d = Reflector::create_typed_decorator::<BTreeMap<String, String>>(None);
    d.apply(
        &r,
        a.clone(),
        Some(BTreeMap::from([
            ("a".into(), "1".into()),
            ("both".into(), "old".into()),
        ])),
    )
    .unwrap();
    d.apply(
        &r,
        b.clone(),
        Some(BTreeMap::from([
            ("b".into(), "2".into()),
            ("both".into(), "new".into()),
        ])),
    )
    .unwrap();
    let merged: BTreeMap<String, String> = d.get_all_and_merge(&r, &[a, b]).unwrap();
    assert_eq!(
        merged,
        BTreeMap::from([
            ("a".into(), "1".into()),
            ("b".into(), "2".into()),
            ("both".into(), "new".into())
        ])
    );
}

fn callback() -> HandlerCallback {
    Arc::new(|_, _, _, _| Box::pin(async { Ok(Arc::new(HttpValue::Null) as Instance) }))
}
fn route(name: &str, method: &str, paths: &[&str]) -> RouteDefinition {
    RouteDefinition {
        path: paths.iter().map(|v| (*v).to_owned()).collect(),
        requestMethod: method.into(),
        targetCallback: HandlerMetadata::new(name, callback()),
        methodName: name.into(),
        version: None,
        filters: vec![],
    }
}
#[test]
fn paths_explorer_keeps_order_method_and_callback_identity() {
    let mut methods = vec![
        route("getTest", "GET", &["test"]),
        route("postTest", "POST", &["test"]),
        route("anotherTest", "ALL", &["another-test"]),
        route("getTestUsingArray", "GET", &["foo", "bar"]),
        route("notRoute", "GET", &[]),
    ];
    let changed = callback();
    methods[0].targetCallback.handler = changed.clone();
    let changed_array = callback();
    methods[3].targetCallback.handler = changed_array.clone();
    methods[3].version = Some(vec![Some("2".into())]);
    let paths = PathsExplorer.scanForPaths(&methods);
    assert_eq!(paths.len(), 4);
    assert_eq!(
        paths
            .iter()
            .map(|p| p.requestMethod.as_str())
            .collect::<Vec<_>>(),
        ["GET", "POST", "ALL", "GET"]
    );
    assert_eq!(paths[0].path, ["/test"]);
    assert_eq!(paths[1].path, ["/test"]);
    assert_eq!(paths[2].path, ["/another-test"]);
    assert_eq!(paths[3].path, ["/foo", "/bar"]);
    let first = PathsExplorer
        .exploreMethodMetadata(&methods, "getTest")
        .unwrap();
    assert!(Arc::ptr_eq(&first.targetCallback.handler, &changed));
    let array = PathsExplorer
        .exploreMethodMetadata(&methods, "getTestUsingArray")
        .unwrap();
    assert!(Arc::ptr_eq(&array.targetCallback.handler, &changed_array));
    assert_eq!(array.path, ["/foo", "/bar"]);
    assert_eq!(array.version, Some(vec![Some("2".into())]));
    assert!(
        PathsExplorer
            .exploreMethodMetadata(&methods, "notRoute")
            .is_none()
    );
    assert!(
        PathsExplorer
            .exploreMethodMetadata(&methods, "missing")
            .is_none()
    );
}
#[test]
fn optional_leading_slash_and_empty_route_are_preserved() {
    let routes = vec![
        route("optional", "GET", &["{/:lang}/items"]),
        route("root", "GET", &[""]),
    ];
    let paths = PathsExplorer.scanForPaths(&routes);
    assert_eq!(paths[0].path, ["{/:lang}/items"]);
    assert_eq!(paths[1].path, [""]);
    let explorer = RouterExplorer::new(Arc::new(ApplicationConfig::default()));
    let resolved = explorer
        .explore(&routes, &RoutePathMetadata::default())
        .unwrap();
    assert_eq!(resolved[0].path, "{/:lang}/items");
    assert_eq!(resolved[1].path, "/");
    let pattern =
        nest_core::router::route_conflict_detector::RoutePattern::compile(&resolved[0].path)
            .unwrap();
    assert!(pattern.matches("/items", true).unwrap().is_some());
    assert!(pattern.matches("/vi/items", true).unwrap().is_some());
}

#[test]
fn route_tree_normalizes_mounts_without_breaking_optional_slash() {
    use nest_core::router::utils::flattenRoutePaths;
    use nest_core::{RouteTreeEntry, injector::instance_wrapper::InjectionToken};
    let a = InjectionToken::of::<First>();
    let b = InjectionToken::of::<Second>();
    let c = InjectionToken::of::<Missing>();
    let routes = vec![RouteTreeEntry {
        path: "//parent//".into(),
        module: Some(a.clone()),
        children: vec![RouteTreeEntry {
            path: "{/:lang}".into(),
            module: Some(b.clone()),
            children: vec![RouteTreeEntry {
                path: "//items//".into(),
                module: Some(c.clone()),
                children: vec![],
            }],
        }],
    }];
    assert_eq!(
        flattenRoutePaths(&routes),
        vec![
            // flattenRoutePaths keeps the declared root and normalizes joins.
            (a, "//parent//".into()),
            (b, "/parent{/:lang}".into()),
            (c, "/parent{/:lang}/items".into())
        ]
    );
    assert_eq!(routes[0].path, "//parent//");
}
