use crate::{
    adapters::HttpRequest,
    application_config::{
        ApplicationConfig, ExcludeRouteMetadata, GlobalPrefixOptions, VersioningOptions,
        VersioningType,
    },
    middleware::{
        Middleware, MiddlewareBuilder, RouteInfo, resolver::MiddlewareResolver,
        route_info_path_extractor::RouteInfoPathExtractor,
    },
};
use std::sync::Arc;

#[test]
fn an_empty_uri_version_list_mounts_without_the_default_segment() {
    let config = Arc::new(ApplicationConfig::default());
    config.setGlobalPrefix("api");
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["1".into()],
    });
    let extractor = RouteInfoPathExtractor::new(config);
    let route = RouteInfo::new("/cats", Some("GET")).withVersion(vec![]);

    assert_eq!(extractor.extractPathsFrom(&route), ["/api/cats"]);
    assert_eq!(extractor.extractPathFrom(&route), ["/api/cats"]);
}

#[test]
fn unversioned_wildcard_exclusions_keep_the_original_path() {
    let config = Arc::new(ApplicationConfig::default());
    config.setGlobalPrefix("api");
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["1".into()],
    });
    config.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: vec![ExcludeRouteMetadata {
            path: "/health".into(),
            method: None,
        }],
    });
    let extractor = RouteInfoPathExtractor::new(config);
    let route = RouteInfo::new("/*path", Some("GET"));

    assert_eq!(extractor.extractPathFrom(&route), ["/*path"]);
    assert_eq!(
        extractor.extractExclusionsFrom(&route),
        std::slice::from_ref(&route)
    );
    assert_eq!(
        extractor.extractPathFrom(&route.withVersion(vec![Some("2".into())])),
        ["/api/v2/*path"],
    );
}

#[test]
fn wildcard_mount_covers_prefix_root_and_excluded_paths_at_any_uri_version() {
    let config = Arc::new(ApplicationConfig::default());
    config.setGlobalPrefix("api");
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["1".into()],
    });
    config.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: ["/health", "/status/:code"]
            .into_iter()
            .map(|path| ExcludeRouteMetadata {
                path: path.into(),
                method: Some("GET".into()),
            })
            .collect(),
    });
    let extractor = RouteInfoPathExtractor::new(config.clone());
    let neutral = RouteInfo::new("/*path", None).withVersion(vec![Some("1".into()), None]);
    assert_eq!(
        extractor.extractPathsFrom(&neutral),
        [
            "/api$",
            "/api/*path",
            "/health",
            "/v:nestUriVersion/health",
            "/status/:code",
            "/v:nestUriVersion/status/:code",
        ],
    );

    let restricted = RouteInfo::new("/*path", None).withVersion(vec![Some("2".into())]);
    assert_eq!(
        extractor.extractPathsFrom(&restricted),
        [
            "/api/v2$",
            "/api/v2/*path",
            "/v2/health",
            "/v2/status/:code"
        ],
    );

    for (route, matched, unmatched) in [
        (
            neutral,
            vec![
                "/api",
                "/api/v2",
                "/health",
                "/v42/health",
                "/v42/status/200",
            ],
            vec!["/v42/health/child", "/v42/status"],
        ),
        (
            restricted,
            vec!["/api/v2", "/api/v2/users", "/v2/health", "/v2/status/200"],
            vec!["/api", "/api/v1/users", "/v42/health", "/v42/status/200"],
        ),
    ] {
        let mut builder = MiddlewareBuilder::forApplication(config.clone());
        let middleware: Middleware = Arc::new(|_, _, next| next());
        builder
            .apply(vec![middleware])
            .forRoutes(vec![route])
            .unwrap();
        let middleware_config = builder.build();
        for path in matched {
            assert_eq!(
                MiddlewareResolver
                    .resolveInstances(&middleware_config, &HttpRequest::new("GET", path))
                    .unwrap()
                    .len(),
                1,
                "{path}",
            );
        }
        for path in unmatched {
            assert!(
                MiddlewareResolver
                    .resolveInstances(&middleware_config, &HttpRequest::new("GET", path))
                    .unwrap()
                    .is_empty(),
                "{path}",
            );
        }
    }
}

#[test]
fn logical_uri_paths_cover_neutral_default_explicit_and_excluded_prefix() {
    let config = Arc::new(ApplicationConfig::default());
    config.setGlobalPrefix("api");
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["1".into(), "1".into()],
    });
    config.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: vec![ExcludeRouteMetadata {
            path: "/health".into(),
            method: Some("GET".into()),
        }],
    });
    let extractor = RouteInfoPathExtractor::new(config.clone());
    assert_eq!(
        extractor.extractPathsFrom(&RouteInfo::new("/cats", Some("GET"))),
        ["/api/cats", "/api/v1/cats"]
    );
    assert_eq!(
        extractor.extractPathsFrom(
            &RouteInfo::new("/cats", Some("GET")).withVersion(vec![Some("3".into())])
        ),
        ["/api/v3/cats"]
    );
    assert_eq!(
        extractor.extractPathsFrom(&RouteInfo::new("/health", Some("GET"))),
        ["/health", "/v1/health"]
    );
    let mut builder = MiddlewareBuilder::forApplication(config);
    let m: Middleware = Arc::new(|_, _, next| next());
    builder
        .apply(vec![m])
        .forRoutes(vec![RouteInfo::new("/", None)])
        .unwrap();
    let config = builder.build();
    for path in ["/api/cats", "/api/v1/cats", "/health", "/v1/health"] {
        assert_eq!(
            MiddlewareResolver
                .resolveInstances(&config, &HttpRequest::new("GET", path))
                .unwrap()
                .len(),
            1,
            "{path}"
        );
    }
    assert!(
        MiddlewareResolver
            .resolveInstances(&config, &HttpRequest::new("POST", "/health"))
            .unwrap()
            .is_empty()
    );
    assert!(
        MiddlewareResolver
            .resolveInstances(&config, &HttpRequest::new("GET", "/health/child"))
            .unwrap()
            .is_empty()
    );
}
#[test]
fn controller_routes_on_other_side_of_prefix_are_mounted_without_exclusion_broadening() {
    use crate::router::{
        interfaces::route_path_metadata_interface::RoutePathMetadata,
        paths_explorer::RouteDefinition, router_execution_context::HandlerMetadata,
        router_explorer::RouterExplorer,
    };
    let config = Arc::new(ApplicationConfig::default());
    config.setGlobalPrefix("api");
    config.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: vec![ExcludeRouteMetadata {
            path: "/files".into(),
            method: None,
        }],
    });
    let definition = |path: &str| RouteDefinition {
        path: vec![path.into()],
        requestMethod: "GET".into(),
        methodName: "find".into(),
        version: None,
        targetCallback: HandlerMetadata::new(
            "find",
            Arc::new(|_, _, _, _| {
                Box::pin(async { Ok(Arc::new(()) as crate::injector::instance_wrapper::Instance) })
            }),
        ),
        filters: vec![],
    };
    let routes = RouterExplorer::new(config.clone())
        .explore(
            &[definition("/"), definition("/:id")],
            &RoutePathMetadata {
                ctrlPath: vec!["/files".into()],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(routes[0].path, "/files");
    assert_eq!(routes[1].path, "/api/files/:id");
    assert_eq!(routes[1].rawPath.as_deref(), Some("/files/:id"));
    let extractor = RouteInfoPathExtractor::new(config.clone()).withControllerRoutes(&routes);
    let mounts = extractor.extractMountRoutesFrom(&RouteInfo::new("/files", None));
    assert!(mounts.iter().any(|r| r.path == "/api/files/:id"));
    assert!(
        !extractor
            .extractExclusionsFrom(&RouteInfo::new("/files", None))
            .iter()
            .any(|r| r.path == "/api/files/:id")
    );
    let mut builder = MiddlewareBuilder::forApplicationWithRoutes(config, &routes);
    let m: Middleware = Arc::new(|_, _, next| next());
    builder
        .apply(vec![m])
        .forRoutes(vec![RouteInfo::new("/files", None)])
        .unwrap();
    for path in ["/files", "/api/files/abc"] {
        assert_eq!(
            MiddlewareResolver
                .resolveInstances(&builder.build(), &HttpRequest::new("GET", path))
                .unwrap()
                .len(),
            1
        );
    }
}

#[test]
fn upstream_mount_matrix() {
    type Row = (
        String,
        bool,
        String,
        Option<Vec<Option<String>>>,
        Vec<String>,
        Vec<String>,
    );
    let rows: Vec<Row> = serde_json::from_str(include_str!("mount-v12.6.3.json")).unwrap();
    assert_eq!(rows.len(), 208);
    for (prefix, uri, path, version, mounts, paths) in rows {
        let config = Arc::new(ApplicationConfig::default());
        config.setGlobalPrefix(&prefix);
        if uri {
            config.enableVersioning(VersioningOptions {
                strategy: VersioningType::Uri,
                defaultVersion: vec!["1".into(), "1".into()],
            });
        }
        config.setGlobalPrefixOptions(GlobalPrefixOptions {
            exclude: ["/health", "/user/:id", "/reports/{*path}"]
                .into_iter()
                .map(|p| ExcludeRouteMetadata {
                    path: p.into(),
                    method: Some("GET".into()),
                })
                .collect(),
        });
        let extractor = RouteInfoPathExtractor::new(config);
        let route = RouteInfo {
            path,
            version,
            method: Some("GET".into()),
        };
        assert_eq!(
            extractor.extractPathsFrom(&route),
            mounts,
            "mount {route:?} prefix={prefix} uri={uri}"
        );
        assert_eq!(
            extractor.extractPathFrom(&route),
            paths,
            "path {route:?} prefix={prefix} uri={uri}"
        );
    }
}

#[test]
fn mountable_patterns_fall_back_to_the_static_ancestor() {
    use crate::middleware::route_info_path_extractor::{isMountable, toMountablePath};
    for (path, expected) in [
        ("/cats/:id", "/cats/:id"),
        ("/files/*path", "/files/*path"),
        ("/api/files/:id?", "/api/files{/*path}"),
        ("/:id?", "{/*path}"),
        ("/api/:id/a(b)", "/api{/*path}"),
    ] {
        assert_eq!(toMountablePath(path), expected);
        assert_eq!(isMountable(path), path == expected);
    }
}

#[test]
fn expanded_exclusions_match_nest() {
    type Row = (bool, bool, String, String, Vec<(String, String)>);
    let rows: Vec<Row> =
        serde_json::from_str(include_str!("expanded-exclusions-v12.6.3.json")).unwrap();
    assert_eq!(rows.len(), 120);
    let mut differences = vec![];
    for (sensitive, uri, path, method, expected) in rows {
        let config = Arc::new(ApplicationConfig::default());
        config.setGlobalPrefix("api");
        if uri {
            config.enableVersioning(VersioningOptions {
                strategy: VersioningType::Uri,
                defaultVersion: vec!["1".into()],
            });
        }
        config.setGlobalPrefixOptions(GlobalPrefixOptions {
            exclude: ["/health", "/user/:id", "/reports/{*path}"]
                .into_iter()
                .map(|p| ExcludeRouteMetadata {
                    path: p.into(),
                    method: Some("GET".into()),
                })
                .collect(),
        });
        let extractor = RouteInfoPathExtractor::new(config).withCaseSensitivity(sensitive);
        let actual = extractor
            .extractExclusionsFrom(&RouteInfo::new(&path, Some(&method)))
            .into_iter()
            .map(|r| (r.path, r.method.unwrap()))
            .collect::<Vec<_>>();
        if actual != expected {
            differences.push((sensitive, uri, path, method, actual, expected));
        }
    }
    assert!(differences.is_empty(), "{differences:?}");
}

#[test]
fn route_config_is_stable_until_the_next_refresh() {
    let config = Arc::new(ApplicationConfig::default());
    config.setGlobalPrefix("first");
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["1".into()],
    });
    let before = RouteInfoPathExtractor::new(config.clone());
    config.setGlobalPrefix("second");
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["2".into()],
    });
    let after = RouteInfoPathExtractor::new(config);
    let route = RouteInfo::new("/items", Some("GET"));
    assert_eq!(
        before.extractPathsFrom(&route),
        ["/first/items", "/first/v1/items"]
    );
    assert_eq!(
        after.extractPathsFrom(&route),
        ["/second/items", "/second/v2/items"]
    );
}

#[test]
fn versioned_controller_coverage_matches_nest() {
    use crate::router::{
        interfaces::resolved_route_interface::ResolvedRoute,
        router_execution_context::HandlerMetadata,
    };
    type Row = (
        Option<String>,
        Option<String>,
        String,
        Vec<String>,
        Vec<(String, String, String)>,
    );
    let rows: Vec<Row> =
        serde_json::from_str(include_str!("controller-coverage-v12.6.3.json")).unwrap();
    assert_eq!(rows.len(), 18);
    let config = Arc::new(ApplicationConfig::default());
    config.set_global_prefix_config(
        "api",
        GlobalPrefixOptions {
            exclude: vec![ExcludeRouteMetadata {
                path: "/files/:id".into(),
                method: Some("GET".into()),
            }],
        },
    );
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["1".into()],
    });
    let mut controllers = vec![];
    for version in ["1", "2"] {
        for raw in ["/files/*tail", "/files/:id?"] {
            let handler = HandlerMetadata::new(
                "find",
                Arc::new(|_, _, _, _| {
                    Box::pin(async {
                        Ok(Arc::new(()) as crate::injector::instance_wrapper::Instance)
                    })
                }),
            );
            // The second raw path models an adapter-specific optional parameter.
            let mut target =
                ResolvedRoute::new("GET", format!("/v{version}/files/*tail"), handler).unwrap();
            target.path = format!("/v{version}{raw}");
            target.rawPath = Some(raw.into());
            target.version = Some(vec![Some(version.into())]);
            controllers.push(target);
        }
    }
    let ext = RouteInfoPathExtractor::new(config).withControllerRoutes(&controllers);
    for (method, version, path, mounts, covered) in rows {
        let route = RouteInfo {
            path,
            method,
            version: version.map(|v| vec![Some(v)]),
        };
        assert_eq!(ext.extractPathsFrom(&route), mounts, "{route:?}");
        let mapped = ext
            .extractControllerRoutesCoveredBy(&route)
            .into_iter()
            .map(|r| {
                (
                    r.path,
                    r.method.unwrap(),
                    r.version.unwrap()[0].clone().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(mapped, covered, "{route:?}");
    }
}

#[test]
fn covered_exclusions_are_anchored_and_added_once_after_explicit_routes() {
    let cfg = Arc::new(ApplicationConfig::default());
    cfg.setGlobalPrefix("api");
    cfg.setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: ["/files/a", "/files/b", "/files/a/child", "/files/a"]
            .into_iter()
            .map(|path| ExcludeRouteMetadata {
                path: path.into(),
                method: Some("GET".into()),
            })
            .collect(),
    });
    let ext = RouteInfoPathExtractor::new(cfg.clone());
    assert!(
        ext.extractExcludedRoutesCoveredBy(&RouteInfo::new("/files", None))
            .is_empty()
    );
    assert!(
        ext.extractExcludedRoutesCoveredBy(&RouteInfo::new("/*tail", None))
            .is_empty()
    );
    let dynamic = RouteInfo::new("/files/:id", Some("GET"));
    let mut b = MiddlewareBuilder::forApplication(cfg);
    let m: Middleware = Arc::new(|_, _, next| next());
    b.apply(m)
        .forRoutes([
            dynamic,
            RouteInfo::new("/files/b", Some("GET")),
            RouteInfo::new("/last", Some("POST")),
        ])
        .unwrap();
    let entries = b.build();
    let paths: Vec<_> = entries[0]
        .forRoutes
        .iter()
        .map(|r| r.routeInfo().path.as_str())
        .collect();
    assert_eq!(
        paths,
        ["/api/files/:id", "/files/b", "/api/last", "/files/a"]
    );
}

#[test]
fn mapper_preserves_version_method_and_extractor_snapshot() {
    use crate::middleware::{
        routes_mapper::RoutesMapper,
        utils::{isStaticPath, stripEndSlashes},
    };
    let config = Arc::new(ApplicationConfig::default());
    let extractor = RouteInfoPathExtractor::new(config.clone());
    assert!(extractor.getVersioningOptions().is_none());
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["1".into()],
    });
    assert!(extractor.getVersioningOptions().is_none());
    let current = RouteInfoPathExtractor::new(config);
    assert_eq!(
        current.getVersioningOptions().unwrap().defaultVersion,
        ["1"]
    );
    let info = RouteInfo::new("items", Some("post")).withVersion(vec![None, Some("2".into())]);
    assert_eq!(
        RoutesMapper.getRouteInfoFromPath("items"),
        RouteInfo::new("/items", None)
    );
    assert_eq!(
        RoutesMapper.getRouteInfoFromObject(&info),
        RouteInfo::new("/items", Some("POST")).withVersion(info.version.clone().unwrap())
    );
    assert_eq!(stripEndSlashes("/items///"), "/items");
    assert_eq!(stripEndSlashes("///"), "");
    assert!(isStaticPath("/items/list"));
    assert!(!isStaticPath("/items/:key"));
}
