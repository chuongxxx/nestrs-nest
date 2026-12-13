use crate::{
    adapters::HttpRequest,
    application_config::{VersioningOptions, VersioningType},
    middleware::{RouteInfo, utils::*},
};
fn v(strategy: VersioningType) -> VersioningOptions {
    VersioningOptions {
        strategy,
        defaultVersion: vec![],
    }
}
#[test]
fn quoted_media_type_first_version_across_ranges_and_headers() {
    for (value, expected) in [
        (
            r#"text/html, application/json; charset=utf-8;v="2""#,
            Some("2"),
        ),
        (
            r#"application/json; note="a;v=bad, b";v="3\"beta""#,
            Some("3\"beta"),
        ),
        (r#"text/html;v=1, application/json;v=2"#, Some("1")),
        (r#"text/html; note="a;v=bad"#, None),
    ] {
        assert_eq!(
            getMediaTypeVersion([value], "v=").as_deref(),
            expected,
            "{value}"
        );
    }
    assert_eq!(
        getMediaTypeVersion(["text/html", "application/json;v=4"], "v=").as_deref(),
        Some("4")
    );
}
#[test]
fn mixed_neutral_version_does_not_match_unrelated_version() {
    let options = v(VersioningType::Header("X-Version".into()));
    let mixed = Some(vec![None, Some("2".into())]);
    let neutral = Some(vec![None]);
    let mut req = HttpRequest::new("GET", "/x");
    assert!(matchesRequestedVersion(&req, Some(&options), &mixed, false));
    req.setHeader("x-version", "3");
    assert!(!matchesRequestedVersion(
        &req,
        Some(&options),
        &mixed,
        false
    ));
    assert!(matchesRequestedVersion(
        &req,
        Some(&options),
        &neutral,
        false
    ));
    assert!(!createRequestedVersionMatcher(&req, Some(&options))(&mixed));
    req.setHeader("x-version", "2");
    assert!(matchesRequestedVersion(&req, Some(&options), &mixed, false));
    assert!(createRequestedVersionMatcher(&req, Some(&options))(&mixed));
}
#[test]
fn exclusion_checks_all_requested_versions_and_ambiguous_paths() {
    let options = v(VersioningType::Header("X-Version".into()));
    let excluded = mapToExcludeRoute(vec![
        RouteInfo::new("/hook/:id", Some("POST")).withVersion(vec![Some("2".into())]),
    ])
    .unwrap();
    let mut req = HttpRequest::new("POST", "/hook/123?x=1");
    req.setHeader("x-version", "2");
    assert!(isMiddlewareRouteExcludedWithVersion(
        &excluded,
        &req,
        Some(&options)
    ));
    for path in [
        "/hook/%2e",
        "/hook/%252f",
        "/hook/%",
        "/hook/%0",
        "/hook/%GG",
        "/hook/%3b",
        "/hook/%00",
        "/hook/%2F",
        "/hook/%5c",
        "/hook/%0D",
        "/hook/%E2%80%A8",
        "/hook/..",
        "/hook/1;extra",
        "/hook/a#b",
        "/hook/a\\b",
        "http://host/hook/a",
        "/hook//a",
    ] {
        req.path = path.into();
        assert!(
            !isMiddlewareRouteExcludedWithVersion(&excluded, &req, Some(&options)),
            "{path}"
        );
    }
    req.path = "/hook/123".into();
    req.headers.get_mut("x-version").unwrap().push("3".into());
    assert!(!isMiddlewareRouteExcludedWithVersion(
        &excluded,
        &req,
        Some(&options)
    ));
    assert!(!isMiddlewareRouteExcludedWithVersion(
        &excluded,
        &req,
        Some(&v(VersioningType::Custom))
    ));
    assert!(mapToExcludeRoute(vec![RouteInfo::new("/bad/(regex)", None)]).is_err());
}

#[test]
fn custom_version_extraction_is_frozen_per_request_and_exclusions_are_conservative() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let options = v(VersioningType::custom(move |_| {
        count.fetch_add(1, Ordering::SeqCst);
        vec!["3".into(), "2".into(), "3".into()]
    }));
    let exclusions = mapToExcludeRoute(vec![
        RouteInfo::new("/hook", Some("POST")).withVersion(vec![Some("3".into())]),
    ])
    .unwrap();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let options = &options;
            let exclusions = &exclusions;
            scope.spawn(move || {
                let mut request = HttpRequest::new("POST", "/hook");
                prepareRequestedVersions(&mut request, Some(options)).unwrap();
                for _ in 0..20 {
                    assert_eq!(
                        getRequestedVersions(&request, options).unwrap(),
                        ["3", "2", "3"]
                    );
                    assert!(!isMiddlewareRouteExcludedWithVersion(
                        exclusions,
                        &request,
                        Some(options)
                    ));
                    assert!(matchesRequestedVersion(
                        &request,
                        Some(options),
                        &Some(vec![Some("2".into())]),
                        false
                    ));
                }
            });
        }
    });
    assert_eq!(calls.load(Ordering::SeqCst), 8);
}

#[test]
fn escaped_nested_and_encoded_exclusions_match_the_raw_adapter() {
    use crate::middleware::utils::isMiddlewareRouteExcludedRaw;
    let rows: Vec<(String, Option<String>, Option<bool>)> =
        serde_json::from_str(include_str!("middleware-patterns-v12.6.3.json")).unwrap();
    assert_eq!(rows.len(), 183);
    for (path, url, want) in rows {
        let rule = compileExcludedPath(RouteInfo::new(&path, Some("GET")));
        assert_eq!(rule.is_ok(), want.is_some(), "{path}");
        assert_eq!(
            crate::middleware::route_info_path_extractor::isMountable(&path),
            want.is_some(),
            "{path}"
        );
        if let (Some(url), Some(want)) = (url, want) {
            let rule =
                rule.unwrap()
                    .withMatchingOptions(crate::adapters::HttpRouteMatchingOptions {
                        caseSensitive: false,
                        caseSensitiveParamSuffix: true,
                        ..Default::default()
                    });
            assert_eq!(
                isMiddlewareRouteExcludedRaw(&[rule], &HttpRequest::new("GET", &url), None, &[]),
                want,
                "{path} {url}"
            );
        }
    }
}

#[test]
fn method_case_and_trailing_slash_matrix_matches_nest() {
    type Row = (bool, bool, String, String, String, bool);
    let rows: Vec<Row> =
        serde_json::from_str(include_str!("middleware-match-v12.6.3.json")).unwrap();
    assert_eq!(rows.len(), 540);
    let mut differences = vec![];
    for (sensitive, ignore, path, method, url, expected) in rows {
        let rule = compileExcludedPath(RouteInfo::new(&path, Some("GET")))
            .unwrap()
            .withCaseSensitivity(sensitive)
            .withPathOptions(crate::adapters::HttpSecurityRouteMatchingOptions {
                ignoreTrailingSlash: ignore,
                maxParamLength: None,
            });
        let actual = isMiddlewareRouteExcluded(&[rule], &HttpRequest::new(&method, &url)).unwrap();
        if actual != expected {
            differences.push((sensitive, ignore, path, method, url, expected));
        }
    }
    assert!(differences.is_empty(), "{differences:?}");
}

#[test]
fn tokens_and_typed_middleware_metadata_survive_wrapping() {
    use crate::middleware::{Middleware, MiddlewareEntry};
    use std::sync::Arc;
    let callback: Middleware = Arc::new(|_, _, next| next());
    let entry = MiddlewareEntry::from(callback);
    assert!(!entry.isMiddlewareClass());
    let MiddlewareEntry::Bound { name, .. } = entry else {
        panic!("missing token")
    };
    assert_eq!(name.len(), 21);
    assert_ne!(name, assignToken(None));
    assert_eq!(assignToken(Some("Logger")), "Logger");
    let metadata = [None, Some("use"), Some("r#use"), Some("other")].map(|method| {
        nest_common::NativeMetadataEntry {
            key: "key".into(),
            method: method.map(str::to_owned),
            value: nest_common::MetadataValue::String("value".into()),
        }
    });
    let callback: Middleware = Arc::new(|_, _, next| next());
    let annotated = MiddlewareEntry::from(callback).withMetadata(&metadata);
    let MiddlewareEntry::Bound {
        metadata: values, ..
    } = annotated
    else {
        panic!("missing bound metadata")
    };
    assert_eq!(values.len(), 3);
    let copied = copyMetadata(&metadata);
    assert_eq!(copied.len(), 3);
    assert!(copied.iter().all(|m| m.method.as_deref() != Some("other")));
}

#[test]
fn standalone_exclusions_and_adapter_case_override() {
    let rules = mapToExcludeRoute(vec![RouteInfo::new("Files/:id/", Some("GET"))]).unwrap();
    let req = HttpRequest::new("GET", "/files/7/");
    assert!(isMiddlewareRouteExcluded(&rules, &req).unwrap());
    let strict = rules[0].clone().withCaseSensitivity(true);
    assert!(!isMiddlewareRouteExcluded(&[strict], &req).unwrap());
    assert!(!rules[0].matchesSecurityExclusion("/files/7", "GET", None));
}
#[test]
fn parameterized_string_mounts_cover_only_segment_descendants() {
    let bare = CompiledRoute::new(RouteInfo::new("/users/:id/files", None)).unwrap();
    let exact = CompiledRoute::new(RouteInfo::new("/users/:id/files", Some("ALL"))).unwrap();
    let path = HttpRequest::new("GET", "/users/17/files/a.png?x=1");
    assert!(bare.matchesMount(&path).unwrap());
    assert!(!exact.matchesMount(&path).unwrap());
    assert!(
        !bare
            .matchesMount(&HttpRequest::new("GET", "/users/17/filesMore/a"))
            .unwrap()
    );
}

#[test]
fn competing_served_pattern_requires_exact_slash_exclusion() {
    use crate::router::{
        interfaces::resolved_route_interface::ResolvedRoute,
        router_execution_context::HandlerMetadata,
    };
    use std::sync::Arc;
    let handler = HandlerMetadata::new(
        "find",
        Arc::new(|_, _, _, _| {
            Box::pin(async { Ok(Arc::new(()) as crate::injector::instance_wrapper::Instance) })
        }),
    );
    let served = ResolvedRoute::new("GET", "/cats/{*rest}", handler).unwrap();
    let req = HttpRequest::new("GET", "/cats/");
    let rules = mapToExcludeRoute(vec![RouteInfo::new("/cats", Some("GET"))]).unwrap();
    assert!(isMiddlewareRouteExcludedForRoutes(&rules, &req, None, &[]));
    assert!(!isMiddlewareRouteExcludedForRoutes(
        &rules,
        &req,
        None,
        &[served.clone()]
    ));
    let both = mapToExcludeRoute(vec![
        RouteInfo::new("/cats", Some("GET")),
        RouteInfo::new("/cats/{*rest}", Some("GET")),
    ])
    .unwrap();
    assert!(isMiddlewareRouteExcludedForRoutes(
        &both,
        &req,
        None,
        &[served]
    ));
}
