use crate::{
    adapters::HttpRequest,
    middleware::{
        builder::{Middleware, MiddlewareBuilder},
        resolver::MiddlewareResolver,
        routes_mapper::RouteInfo,
    },
};
use std::sync::Arc;
#[test]
fn distinct_mounts_keep_separate_handlers_and_exclude_exact() {
    let mw: Middleware = Arc::new(|_, _, next| next());
    let mut builder = MiddlewareBuilder::default();
    builder
        .apply(vec![mw])
        .exclude(vec![RouteInfo::new("/users/me", None)])
        .forRoutes(vec![
            RouteInfo::new("/users", None),
            RouteInfo::new("/users/:id", Some("GET")),
        ])
        .unwrap();
    let configs = builder.build();
    let resolve = |p| {
        MiddlewareResolver
            .resolveInstances(&configs, &HttpRequest::new("GET", p))
            .unwrap()
            .len()
    };
    assert_eq!(resolve("/users/me"), 0);
    assert_eq!(resolve("/users/me/sub"), 1);
    assert_eq!(resolve("/users/123"), 2);
    assert_eq!(resolve("/users2"), 0);
}
#[test]
fn version_exclusions_and_get_head_mount_do_not_skip_unrelated_requests() {
    use crate::application_config::{VersioningOptions, VersioningType};
    let options = VersioningOptions {
        strategy: VersioningType::MediaType("v=".into()),
        defaultVersion: vec![],
    };
    let mut builder = MiddlewareBuilder::default();
    let mw: Middleware = Arc::new(|_, _, next| next());
    builder
        .apply(vec![mw])
        .exclude(vec![
            RouteInfo::new("/users", Some("GET")).withVersion(vec![Some("2".into())]),
        ])
        .forRoutes(vec![RouteInfo::new("/users", Some("GET"))])
        .unwrap();
    let c = builder.build();
    let mut req = HttpRequest::new("GET", "/users");
    req.setHeader("Accept", r#"text/html, application/json;v="2""#);
    let resolve = |r: &HttpRequest| {
        MiddlewareResolver
            .resolveInstancesInContext(&c, r, None, Some(&options))
            .unwrap()
            .len()
    };
    assert_eq!(resolve(&req), 0);
    req.setHeader("Accept", "application/json;v=3");
    assert_eq!(resolve(&req), 1);
    req.method = "HEAD".into();
    req.setHeader("Accept", "application/json;v=2");
    assert_eq!(resolve(&req), 0); // GET exclusions also cover HEAD for the same version.
    req.setHeader("Accept", "application/json;v=3");
    assert_eq!(resolve(&req), 1);
}

#[test]
fn exclusions_are_mapped_when_declared_and_accumulate_without_second_prefix() {
    use crate::ApplicationConfig;
    let config = Arc::new(ApplicationConfig::default());
    config.setGlobalPrefix("api");
    let mut builder = MiddlewareBuilder::forApplication(config);
    let mw: Middleware = Arc::new(|_, _, next| next());
    let proxy = builder
        .apply(vec![mw])
        .exclude("users/me")
        .exclude(["users/guest"]);
    assert_eq!(
        proxy.getExcludedRoutes(),
        &[
            RouteInfo::new("/api/users/me", None),
            RouteInfo::new("/api/users/guest", None)
        ]
    );
    proxy.forRoutes("users").unwrap();
    for (path, count) in [
        ("/api/users/me", 0),
        ("/api/users/guest", 0),
        ("/api/users/1", 1),
    ] {
        assert_eq!(
            MiddlewareResolver
                .resolveInstances(&builder.build(), &HttpRequest::new("GET", path))
                .unwrap()
                .len(),
            count
        );
    }
}

#[test]
fn static_overlap_matrix_agrees_with_nest_builder() {
    type Case = (String, String, Option<String>, Option<String>, usize);
    let cases: Vec<Case> = serde_json::from_str(include_str!("overlap-v12.6.3.json")).unwrap();
    assert_eq!(cases.len(), 256);
    for (pattern, literal, a, b, count) in cases {
        let mut builder = MiddlewareBuilder::new();
        builder
            .apply(vec![])
            .forRoutes([
                RouteInfo::new(&pattern, a.as_deref()),
                RouteInfo::new(&literal, b.as_deref()),
            ])
            .unwrap();
        assert_eq!(
            builder.build()[0].forRoutes.len(),
            count,
            "{pattern} {literal} {a:?} {b:?}"
        );
    }
}

#[test]
fn version_aliases_share_one_invocation_per_route_and_configuration() {
    let mut builder = MiddlewareBuilder::new();
    let first: Middleware = Arc::new(|_, _, next| next());
    let second: Middleware = Arc::new(|_, _, next| next());
    let route = RouteInfo::new("/users/:id", Some("GET"));
    builder
        .apply(vec![first.clone(), second.clone()])
        .forRoutes([
            route.clone().withVersion(vec![Some("1".into())]),
            route.clone().withVersion(vec![Some("2".into())]),
            RouteInfo::new("/:resource/me", Some("GET")),
        ])
        .unwrap();
    builder.apply(vec![first.clone()]).forRoutes(route).unwrap();
    let config = builder.build();
    for _ in 0..2 {
        let resolved = MiddlewareResolver
            .resolveInstances(&config, &HttpRequest::new("GET", "/users/me"))
            .unwrap();
        assert_eq!(resolved.len(), 5);
        for (actual, expected) in resolved
            .iter()
            .zip([&first, &second, &first, &second, &first])
        {
            assert!(Arc::ptr_eq(actual, expected));
        }
    }
}

#[test]
fn mixed_middleware_and_invalid_methods_are_transactional() {
    use crate::middleware::{MiddlewareEntry, MiddlewareTarget};
    let m: Middleware = Arc::new(|_, _, next| next());
    let mut b = MiddlewareBuilder::new();
    b.apply((m.clone(), [MiddlewareEntry::from(m.clone())], m.clone()))
        .forRoutes("/one".and(RouteInfo::new("two", Some("QUERY"))))
        .unwrap()
        .apply(m.clone())
        .forRoutes("/three")
        .unwrap();
    assert_eq!(b.build()[0].middleware.len(), 3);
    assert_eq!(b.build()[0].forRoutes.len(), 2);
    assert!(
        b.apply(m.clone())
            .exclude(RouteInfo::new("/bad", Some("BAD")))
            .forRoutes("*")
            .is_err()
    );
    assert!(
        b.apply(m)
            .forRoutes(RouteInfo::new("/bad", Some("BAD")))
            .is_err()
    );
    assert_eq!(b.build().len(), 2);
}
#[test]
fn excluded_classes_keep_independent_wrappers_and_callbacks_keep_identity() {
    use crate::middleware::MiddlewareEntry;
    let m: Middleware = Arc::new(|_, _, next| next());
    let class = MiddlewareEntry::Class(Arc::new(move |_| m.clone()));
    let mut b = MiddlewareBuilder::new();
    b.apply([class.clone(), class.clone()])
        .forRoutes("/one")
        .unwrap()
        .apply([class.clone(), class])
        .exclude("/skip")
        .forRoutes("/two")
        .unwrap();
    assert_eq!(b.build()[0].middleware.len(), 1);
    assert_eq!(b.build()[1].middleware.len(), 2);
}

#[test]
fn nested_groups_and_long_static_routes_use_middleware_limits() {
    use crate::middleware::{route_info_path_extractor::isMountable, utils::compileExcludedPath};
    let mut b = MiddlewareBuilder::new();
    let m: Middleware = Arc::new(|_, _, next| next());
    let long = "/s".repeat(140);
    let many = (0..36)
        .map(|i| format!(":p{i}"))
        .collect::<Vec<_>>()
        .join("-");
    for path in [
        long,
        format!("/{many}"),
        r"/a/\:fixed".to_string(),
        "/a{/:id{.:ext}}".into(),
    ] {
        assert!(isMountable(&path), "{path}");
        let route = RouteInfo::new(path, Some("GET"));
        assert!(compileExcludedPath(route.clone()).is_ok());
        b.apply(m.clone()).forRoutes(route).unwrap();
    }
    b.apply(m)
        .forRoutes(["/a{/:id{.:ext}}", "/a/b.txt"])
        .unwrap();
    assert_eq!(b.build().last().unwrap().forRoutes.len(), 1);
}
