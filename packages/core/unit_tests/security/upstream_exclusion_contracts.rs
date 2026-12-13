//! Static source migration cases from cross-origin-protection.spec.ts.
use super::*;
use crate::middleware::RouteInfo;

fn protected(paths: &[&str]) -> CrossOriginProtection {
    CrossOriginProtection::new(Default::default())
        .unwrap()
        .resolveExclusions(
            paths
                .iter()
                .map(|path| RouteInfo::new(*path, Some("POST")))
                .collect(),
        )
        .unwrap()
}
fn cross_site(method: &str, path: &str) -> HttpRequest {
    let mut request = HttpRequest::new(method, path);
    request.method = method.to_owned();
    request.setHeader("Sec-Fetch-Site", "cross-site");
    request
}
fn excluded(
    p: &CrossOriginProtection,
    path: &str,
    matching: HttpSecurityRouteMatchingOptions,
) -> bool {
    p.checkRequest(&cross_site("POST", path), "POST", path, None, matching)
        .is_none()
}
#[test]
fn safe_methods_are_case_sensitive_and_forwarded_host_is_untrusted() {
    let p = CrossOriginProtection::new(Default::default()).unwrap();
    for method in ["GET", "HEAD", "OPTIONS"] {
        assert!(p.check(&cross_site(method, "/")).is_none());
    }
    assert!(p.check(&cross_site("get", "/")).is_some());
    let mut request = HttpRequest::new("POST", "/");
    request.setHeader("Origin", "https://attacker.test");
    request.setHeader("Host", "app.test");
    request.setHeader("X-Forwarded-Host", "attacker.test");
    assert!(p.check(&request).is_some());
}
#[test]
fn exact_exclusions_preserve_optional_group_delimiter_and_case() {
    let p = protected(&["/webhooks/*", "/hooks", "/hooks/{*path}"]);
    let strict = HttpSecurityRouteMatchingOptions::default();
    let lenient = HttpSecurityRouteMatchingOptions {
        ignoreTrailingSlash: true,
        ..strict
    };
    assert!(excluded(&p, "/webhooks/", strict));
    assert!(!excluded(&p, "/webhooks", strict));
    assert!(!excluded(&p, "/webhooks/", lenient));
    assert!(excluded(&p, "/webhooks/stripe/", lenient));
    assert!(excluded(&p, "/hooks/", lenient));
    assert!(!excluded(&p, "/HOOKS", strict));
    let literal = protected(&["/hook"]);
    assert!(excluded(&literal, "/hook?x=1", strict));
    assert!(!excluded(&literal, "/hook/", strict));
    assert!(!excluded(&literal, "/hook/", lenient));
}
#[test]
fn adapter_param_length_counts_decoded_values_per_segment() {
    let p = protected(&["/hooks/:id", "/mixed/:from-:to", "/files/{*path}"]);
    let options = HttpSecurityRouteMatchingOptions {
        ignoreTrailingSlash: false,
        maxParamLength: Some(3),
    };
    assert!(excluded(&p, "/hooks/abc", options));
    assert!(!excluded(&p, "/hooks/abcd", options));
    assert!(excluded(&p, "/hooks/%61%62%63", options));
    assert!(!excluded(&p, "/hooks/%61%62%63d", options));
    assert!(excluded(&p, "/mixed/a-bc", options));
    assert!(!excluded(&p, "/mixed/ab-cd", options));
    assert!(excluded(&p, "/files/longer-than-limit", options));
    assert!(!excluded(&p, "/files/a%2fb", options));
}
#[test]
fn invalid_exclusions_rejected_at_configuration() {
    let p = CrossOriginProtection::new(Default::default()).unwrap();
    assert!(p.clone().resolveExclusions(vec![RouteInfo::new("/a", Some("UNREGISTERED"))]).is_err());
    assert!(
        p.clone()
            .resolveExclusions(vec![RouteInfo::new("/a/:", Some("POST"))])
            .is_err()
    );
    assert!(
        p.resolveExclusions(vec![RouteInfo::new("/a", Some("INVALID METHOD"))])
            .is_err()
    );
}
