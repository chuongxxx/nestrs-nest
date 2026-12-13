use crate::{
    application_config::{
        ApplicationConfig, ExcludeRouteMetadata, GlobalPrefixOptions, VersioningOptions,
        VersioningType,
    },
    router::{
        interfaces::route_path_metadata_interface::RoutePathMetadata,
        route_path_factory::RoutePathFactory,
    },
};
use std::sync::Arc;
#[test]
fn uri_prefix_excluded_per_version_and_cross_product() {
    let config = Arc::new(ApplicationConfig::default());
    let versioning = VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec![],
    };
    config.enableVersioning(versioning.clone());
    config.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: vec![ExcludeRouteMetadata {
            path: "/health".into(),
            method: Some("GET".into()),
        }],
    });
    let factory = RoutePathFactory::new(config);
    let mut defaults = RoutePathMetadata {
        controllerVersion: Some(vec![Some("3".into())]),
        ..Default::default()
    };
    assert_eq!(factory.getVersion(&defaults), defaults.controllerVersion);
    defaults.methodVersion = Some(vec![None]);
    assert_eq!(factory.getVersion(&defaults), defaults.methodVersion);
    assert_eq!(factory.getVersionPrefix(&defaults), "v");
    let m = RoutePathMetadata {
        globalPrefix: "api".into(),
        methodPath: vec!["health".into(), "ready".into()],
        methodVersion: Some(vec![None, Some("2".into())]),
        versioningOptions: Some(versioning),
        ..Default::default()
    };
    assert_eq!(
        factory.create(&m, Some("GET")),
        vec!["/health", "/api/ready", "/v2/health", "/api/v2/ready"]
    );
    assert_eq!(
        factory
            .getExcludedRoutePaths()
            .iter()
            .map(|r| r.path.as_str())
            .collect::<Vec<_>>(),
        vec!["/health", "/v2/health"]
    );
    assert_eq!(
        factory.create(&m, Some("POST")),
        vec![
            "/api/health",
            "/api/ready",
            "/api/v2/health",
            "/api/v2/ready"
        ]
    );
}
#[test]
fn exclusion_tracking_does_not_leak_across_reordered_configuration() {
    let config = Arc::new(ApplicationConfig::default());
    let get = |path: &str| ExcludeRouteMetadata {
        path: path.into(),
        method: Some("GET".into()),
    };
    config.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: vec![get("/old"), get("/new")],
    });
    let factory = RoutePathFactory::new(config.clone());
    let versioning = VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec![],
    };
    let m = RoutePathMetadata {
        globalPrefix: "api".into(),
        methodPath: vec!["old".into()],
        methodVersion: Some(vec![Some("3".into())]),
        versioningOptions: Some(versioning),
        ..Default::default()
    };
    assert_eq!(factory.create(&m, Some("GET")), ["/v3/old"]);
    config.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: vec![get("/new"), get("/old")],
    });
    assert_eq!(
        factory
            .getExcludedRoutePaths()
            .iter()
            .map(|r| r.path.as_str())
            .collect::<Vec<_>>(),
        ["/new", "/old"]
    );
    assert_eq!(factory.create(&m, Some("GET")), ["/v3/old"]);
    assert_eq!(
        factory
            .getExcludedRoutePaths()
            .iter()
            .map(|r| r.path.as_str())
            .collect::<Vec<_>>(),
        ["/new", "/v3/old"]
    );
}
#[test]
fn raw_path_and_actual_version_are_preserved_in_each_expanded_route() {
    let config = Arc::new(ApplicationConfig::default());
    let factory = RoutePathFactory::new(config);
    let m = RoutePathMetadata {
        globalPrefix: "api".into(),
        modulePath: vec!["m".into()],
        ctrlPath: vec!["v1".into()],
        methodPath: vec!["x".into()],
        methodVersion: Some(vec![None, Some("2".into())]),
        versioningOptions: Some(VersioningOptions {
            strategy: VersioningType::Uri,
            defaultVersion: vec![],
        }),
        ..Default::default()
    };
    let entries = factory.createEntries(&m, Some("GET"));
    assert_eq!(entries[0].path, "/api/m/v1/x");
    assert_eq!(entries[0].rawPath, "/m/v1/x");
    assert_eq!(entries[0].version, Some(vec![None]));
    assert_eq!(entries[1].path, "/api/v2/m/v1/x");
    assert_eq!(entries[1].rawPath, "/m/v1/x");
    assert_eq!(entries[1].version, Some(vec![Some("2".into())]));
}

#[test]
fn configured_uri_prefix_and_disabled_prefix_are_applied_to_every_version() {
    let config = Arc::new(ApplicationConfig::default());
    let factory = RoutePathFactory::new(config);
    for (prefix, expected) in [
        (Some("release-".into()), "/api/release-2/items"),
        (None, "/api/2/items"),
    ] {
        let m = RoutePathMetadata {
            globalPrefix: "api".into(),
            methodPath: vec!["items".into()],
            methodVersion: Some(vec![Some("2".into()), None]),
            versioningOptions: Some(VersioningOptions {
                strategy: VersioningType::UriPrefix(prefix),
                defaultVersion: vec![],
            }),
            ..Default::default()
        };
        assert_eq!(factory.create(&m, Some("GET")), [expected, "/api/items"]);
    }
}

#[test]
fn repeated_path_and_version_expansions_reach_the_conflict_detector_in_order() {
    let factory = RoutePathFactory::new(Arc::new(ApplicationConfig::default()));
    let metadata = RoutePathMetadata {
        methodPath: vec!["items".into(), "items".into()],
        methodVersion: Some(vec![Some("1".into()), Some("1".into()), Some("2".into())]),
        versioningOptions: Some(VersioningOptions {
            strategy: VersioningType::Uri,
            defaultVersion: vec![],
        }),
        ..Default::default()
    };
    assert_eq!(
        factory.create(&metadata, Some("GET")),
        [
            "/v1/items",
            "/v1/items",
            "/v1/items",
            "/v1/items",
            "/v2/items",
            "/v2/items"
        ]
    );
}

#[test]
fn route_paths_match_upstream_version_and_prefix_matrix() {
    type Case = (
        String,
        Option<String>,
        Option<Vec<Option<String>>>,
        String,
        Vec<String>,
        Vec<String>,
        Vec<String>,
        Vec<String>,
    );
    let cases: Vec<Case> = serde_json::from_str(include_str!("paths-v12.6.3.json")).unwrap();
    let config = Arc::new(ApplicationConfig::default());
    config.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: ["/health", "/user/:id", "/reports/{*path}"]
            .into_iter()
            .map(|path| ExcludeRouteMetadata {
                path: path.into(),
                method: Some("GET".into()),
            })
            .collect(),
    });
    let factory = RoutePathFactory::new(config);
    for (
        i,
        (globalPrefix, method, methodVersion, prefix, modulePath, ctrlPath, methodPath, expected),
    ) in cases.into_iter().enumerate()
    {
        let metadata = RoutePathMetadata {
            globalPrefix,
            methodVersion,
            modulePath,
            ctrlPath,
            methodPath,
            versioningOptions: Some(VersioningOptions {
                strategy: VersioningType::UriPrefix(Some(prefix)),
                defaultVersion: vec![],
            }),
            ..Default::default()
        };
        assert_eq!(
            factory.create(&metadata, method.as_deref()),
            expected,
            "case {i}"
        );
    }
}

#[test]
fn exclusion_matcher_tracks_upstream_decoding_and_segment_limits() {
    use crate::router::{
        route_conflict_detector::RoutePattern,
        utils::{matchesExcludedPath, toExcludedPathMatcher},
    };
    let cases: Vec<(String, Option<usize>, String, bool)> =
        serde_json::from_str(include_str!("exclude-v12.6.3.json")).unwrap();
    for (pattern, limit, path, expected) in cases {
        let compiled = RoutePattern::compile(&pattern).unwrap();
        let matcher = toExcludedPathMatcher(&compiled, limit);
        assert_eq!(
            matchesExcludedPath(&matcher, &path, false, true),
            expected,
            "{pattern} {limit:?} {path}"
        );
    }
}

#[test]
fn empty_fragment_array_produces_no_paths_but_absent_metadata_keeps_root() {
    let factory = RoutePathFactory::new(Arc::new(ApplicationConfig::default()));
    assert!(
        factory
            .appendToAllIfDefined(vec!["/api".into()], &[])
            .is_empty()
    );
    assert_eq!(factory.create(&Default::default(), None), ["/"]);
}

#[test]
fn exclusion_method_sentinels_and_relative_paths() {
    use crate::router::utils::{isRequestMethodAll, isRouteExcluded};
    for method in [None, Some("-1"), Some("ALL"), Some("all")] {
        assert!(isRequestMethodAll(method))
    }
    assert!(!isRequestMethodAll(Some("HEAD")));
    let rule = |method: &str| ExcludeRouteMetadata {
        path: "/cats/:id".into(),
        method: Some(method.into()),
    };
    for path in ["cats/a", "/Cats/a/"] {
        assert!(isRouteExcluded(&[rule("get")], path, "GET"));
        assert!(!isRouteExcluded(&[rule("GET")], path, "HEAD"));
        assert!(isRouteExcluded(&[rule("-1")], path, "POST"));
    }
}
