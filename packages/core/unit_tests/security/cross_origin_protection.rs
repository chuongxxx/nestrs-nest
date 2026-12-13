use crate::{adapters::HttpRequest, security::cross_origin_protection::*};
#[test]
fn cross_origin_decision_cases() {
    let p = CrossOriginProtection::new(Default::default()).unwrap();
    for (method, site, allowed) in [
        ("GET", "cross-site", true),
        ("POST", "same-origin", true),
        ("POST", "none", true),
        ("POST", "same-site", false),
        ("POST", "cross-site", false),
        ("POST", "other", false),
    ] {
        let mut req = HttpRequest::new(method, "/x");
        req.setHeader("Sec-Fetch-Site", site);
        assert_eq!(p.check(&req).is_none(), allowed);
    }
}
#[test]
fn normalize_origin_and_default_port() {
    assert_eq!(
        normalizeTrustedOrigin("HTTPS://EXAMPLE.COM:443").unwrap(),
        "https://example.com"
    );
    for bad in [
        "https://a/",
        "https://a?x",
        "https://a#x",
        "https://user@a",
        "https://*.a",
        "null",
        "https://a:99999",
        "https://a\\b",
    ] {
        assert!(normalizeTrustedOrigin(bad).is_err(), "{bad}");
    }
    let p = CrossOriginProtection::new(Default::default()).unwrap();
    let mut req = HttpRequest::new("POST", "/x");
    req.setHeader("Origin", "https://EXAMPLE.com");
    req.setHeader("Host", "example.com:443");
    assert!(p.check(&req).is_none());
    req.setHeader(":authority", "other.com");
    assert!(p.check(&req).is_some());
}
#[test]
fn repeated_headers_fail_closed_and_trusted_origin_is_exact() {
    let p = CrossOriginProtection::new(CsrfProtectionOptions {
        trustedOrigins: vec!["https://trusted.test".into()],
        exclude: None,
    })
    .unwrap();
    let mut req = HttpRequest::new("POST", "/x");
    req.setHeader("Origin", "https://trusted.test");
    req.setHeader("Sec-Fetch-Site", "cross-site");
    assert!(p.check(&req).is_none());
    req.headers
        .get_mut("origin")
        .unwrap()
        .push("https://other.test".into());
    assert!(p.check(&req).is_some());
    req.headers.remove("origin");
    req.headers.insert(
        "sec-fetch-site".into(),
        vec!["same-origin".into(), "cross-site".into()],
    );
    assert!(p.check(&req).is_some());
}
#[test]
fn excluded_predicate_evaluated_only_on_rejection() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let n = Arc::new(AtomicUsize::new(0));
    let count = n.clone();
    let p = CrossOriginProtection::new(CsrfProtectionOptions {
        trustedOrigins: vec![],
        exclude: Some(Arc::new(move |r| {
            count.fetch_add(1, Ordering::SeqCst);
            r.path == "/webhook"
        })),
    })
    .unwrap();
    let mut req = HttpRequest::new("GET", "/webhook");
    req.setHeader("Sec-Fetch-Site", "cross-site");
    assert!(p.check(&req).is_none());
    assert_eq!(n.load(Ordering::SeqCst), 0);
    req.method = "POST".into();
    assert!(p.check(&req).is_none());
    assert_eq!(n.load(Ordering::SeqCst), 1);
}
#[test]
fn versioned_route_exclusion_fails_closed_for_unrelated_and_ambiguous_paths() {
    use crate::{
        application_config::{VersioningOptions, VersioningType},
        middleware::RouteInfo,
    };
    let protection = CrossOriginProtection::new(Default::default())
        .unwrap()
        .resolveExclusions(vec![
            RouteInfo::new("/hook/:id", Some("POST")).withVersion(vec![Some("2".into())]),
        ])
        .unwrap();
    let version = VersioningOptions {
        strategy: VersioningType::MediaType("v=".into()),
        defaultVersion: vec![],
    };
    let mut req = HttpRequest::new("POST", "/hook/abc");
    req.setHeader("Sec-Fetch-Site", "cross-site");
    req.setHeader("Accept", r#"text/html, application/json;v="2""#);
    assert!(protection.check(&req).is_some());
    assert!(
        protection
            .checkWithVersioning(&req, Some(&version))
            .is_none()
    );
    req.path = "/hook/%2f".into();
    assert!(
        protection
            .checkWithVersioning(&req, Some(&version))
            .is_some()
    );
    req.path = "/hook/abc".into();
    req.setHeader("Accept", "application/json;v=3");
    assert!(
        protection
            .checkWithVersioning(&req, Some(&version))
            .is_some()
    );
    req.setHeader("Accept", "application/json;v=2");
    req.method = "PUT".into();
    assert!(
        protection
            .checkWithVersioning(&req, Some(&version))
            .is_some()
    );
}

#[test]
fn configured_origin_preserves_multiple_terminal_dns_dots() {
    assert_eq!(normalizeTrustedOrigin("https://example.com..").unwrap(), "https://example.com..");
}

#[test]
fn mixed_case_native_request_headers_cannot_bypass_csrf() {
    let protection = CrossOriginProtection::new(Default::default()).unwrap();
    let mut request = HttpRequest::new("POST", "/submit");
    request
        .headers
        .insert("Sec-Fetch-Site".into(), vec!["cross-site".into()]);
    assert!(protection.check(&request).is_some());
    request
        .headers
        .insert("sec-fetch-site".into(), vec!["same-origin".into()]);
    assert!(protection.check(&request).is_some());
}

#[test]
fn canonicalize_configuration_only_and_skip_empty_browser_headers() {
    let p = CrossOriginProtection::new(CsrfProtectionOptions {
        trustedOrigins: vec!["HTTPS://TRUSTED.TEST:443".into()],
        exclude: None,
    })
    .unwrap();
    let mut req = HttpRequest::new("POST", "/");
    req.setHeader("Sec-Fetch-Site", "cross-site");
    req.setHeader("Origin", "https://Trusted.test:443");
    assert!(p.check(&req).is_some());
    req.setHeader("Origin", "https://trusted.test");
    assert!(p.check(&req).is_none());
    req.setHeader("Origin", "https://trusted.test:444");
    assert!(p.check(&req).is_some());
    req.headers.remove("sec-fetch-site");
    req.setHeader("Origin", "");
    assert!(p.check(&req).is_none());
    req.headers.remove("origin");
    req.setHeader("Sec-Fetch-Site", "");
    assert!(p.check(&req).is_none());
    req.setHeader("Origin", "https://other.test");
    assert!(p.check(&req).is_some());
    req.headers.remove("origin");
    req.headers.remove("sec-fetch-site");
    assert!(p.check(&req).is_none());
}

#[test]
fn trusted_origins_use_browser_url_host_serialization() {
    for (input, expected) in [
        ("https://bücher.example:443", "https://xn--bcher-kva.example"),
        ("https://[2001:0db8::1]:444", "https://[2001:db8::1]:444"),
        ("http://127.1:80", "http://127.0.0.1"),
        ("wss://EXAMPLE.org:443", "wss://example.org"),
    ] {
        assert_eq!(normalizeTrustedOrigin(input).unwrap(), expected);
    }
    let p = CrossOriginProtection::new(Default::default()).unwrap();
    let mut req = HttpRequest::new("POST", "/");
    req.setHeader("Origin", "https://example.org");
    req.setHeader("Host", "example.org:0443");
    assert!(p.check(&req).is_some());
}

#[test]
fn exclude_predicate_accepts_only_literal_true() {
    let request = HttpRequest::new("POST", "/");
    for input in ["true", "false", "null", "1", "\"true\"", "{}", "[]"] {
        let value: serde_json::Value = serde_json::from_str(input).unwrap();
        let predicate = CrossOriginProtection::checkedExclude(move |_| value.clone());
        for _ in 0..2 {
            assert_eq!(predicate(&request), input == "true");
        }
    }
}

#[test]
fn nest_origin_configuration_matches_reference_and_strict_mode_is_explicit() {
    let samples: serde_json::Value =
        serde_json::from_str(include_str!("reference-v12.6.3.json")).unwrap();
    for pair in samples["nestOrigins"].as_array().unwrap() {
        let input = pair[0].as_str().unwrap();
        let expected = pair[1].as_str();
        assert_eq!(normalizeTrustedOrigin(input).ok().as_deref(), expected, "{input}");
        let options = || CsrfProtectionOptions {
            trustedOrigins: vec![input.into()],
            ..Default::default()
        };
        assert_eq!(CrossOriginProtection::new(options()).is_ok(), expected.is_some());
        assert!(CrossOriginProtection::strict(options()).is_err());
    }
}
