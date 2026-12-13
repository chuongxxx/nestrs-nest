use crate::{adapters::HttpValue as V, security::security_headers::*};
use std::collections::BTreeMap;
fn obj(p: impl IntoIterator<Item = (&'static str, V)>) -> V {
    V::Object(p.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
#[test]
fn defaults_match_expected_security_headers() {
    let h = resolveSecurityHeaders(&BTreeMap::new()).unwrap();
    assert_eq!(h.headers.len(), 12);
    assert_eq!(h.removeHeaders, vec!["X-Powered-By"]);
    let m: BTreeMap<_, _> = h.headers.into_iter().collect();
    assert_eq!(m["X-Frame-Options"], "SAMEORIGIN");
    assert_eq!(
        m["Strict-Transport-Security"],
        "max-age=31536000; includeSubDomains"
    );
    assert!(m["Content-Security-Policy"].contains("script-src 'self'"));
    assert!(!m.contains_key("Cross-Origin-Embedder-Policy"));
}
#[test]
fn reject_invalid_csp_injection_and_unquoted_keywords() {
    for value in [
        "'self'; script-src *",
        "self",
        "https://ok\nfoo",
        "https://ok, evil",
    ] {
        let opts = [("directives".into(), obj([("scriptSrc", V::from(value))]))]
            .into_iter()
            .collect();
        assert!(serializeContentSecurityPolicy(&opts).is_err(), "{value}");
    }
}
#[test]
fn csp_overrides_and_duplicate_normalization() {
    let opts = [(
        "directives".into(),
        obj([("scriptSrc", V::from("'none'")), ("styleSrc", V::Null)]),
    )]
    .into_iter()
    .collect();
    let csp = serializeContentSecurityPolicy(&opts).unwrap();
    assert!(csp.contains("script-src 'none'"));
    assert!(!csp.contains("style-src"));
    let bad = [(
        "directives".into(),
        obj([
            ("scriptSrc", V::from("'none'")),
            ("script-src", V::from("'self'")),
        ]),
    )]
    .into_iter()
    .collect();
    assert!(serializeContentSecurityPolicy(&bad).is_err());
}
#[test]
fn policy_options_validate_at_configuration() {
    let opts = [
        ("xFrameOptions".into(), obj([("action", V::from("DENY"))])),
        (
            "strictTransportSecurity".into(),
            obj([("maxAge", V::Number(123.9)), ("preload", V::Bool(true))]),
        ),
        ("contentSecurityPolicy".into(), V::Bool(false)),
    ]
    .into_iter()
    .collect();
    let h = resolveSecurityHeaders(&opts).unwrap();
    let m: BTreeMap<_, _> = h.headers.into_iter().collect();
    assert_eq!(m["X-Frame-Options"], "DENY");
    assert_eq!(
        m["Strict-Transport-Security"],
        "max-age=123; includeSubDomains; preload"
    );
    assert!(!m.contains_key("Content-Security-Policy"));
    assert!(
        resolveSecurityHeaders(&[("unknown".into(), V::Bool(true))].into_iter().collect()).is_err()
    );
}

#[test]
fn upstream_vectors_for_messages_cookies_origins_and_security_headers() {
    use crate::helpers::{
        cookies::serialize_cookie::serializeCookie,
        messages::{ROUTE_MAPPED_MESSAGE, VERSIONED_ROUTE_MAPPED_MESSAGE},
        router_method_factory::REQUEST_METHOD_MAP,
    };
    use crate::security::cross_origin_protection::normalizeTrustedOrigin;
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("reference-v12.6.3.json")).unwrap();
    let messages = fixtures["messages"].as_array().unwrap();
    assert_eq!(messages.len(), REQUEST_METHOD_MAP.len());
    for (method, expected) in REQUEST_METHOD_MAP.iter().zip(messages) {
        assert_eq!(expected[0], ROUTE_MAPPED_MESSAGE("/v", method));
        assert_eq!(
            expected[1],
            VERSIONED_ROUTE_MAPPED_MESSAGE("/v", method, &[None, Some("2".into())])
        );
    }
    for pair in fixtures["cookies"].as_array().unwrap() {
        assert_eq!(
            pair[1],
            serializeCookie("sid", pair[0].as_str().unwrap(), &Default::default()).unwrap()
        );
    }
    for pair in fixtures["origins"].as_array().unwrap() {
        let input = pair[0].as_str().unwrap();
        assert_eq!(
            normalizeTrustedOrigin(input).ok().as_deref(),
            pair[1].as_str(),
            "{input}"
        );
    }
    for pair in fixtures["headers"].as_array().unwrap() {
        let V::Object(input) =
            nest_common::contracts::json_value::from_json(pair[0].clone()).unwrap()
        else {
            panic!()
        };
        let actual = resolveSecurityHeaders(&input).ok().map(|result| {
            serde_json::json!({
                "headers":result.headers, "removeHeaders":result.removeHeaders
            })
        });
        assert_eq!(actual.unwrap_or_default(), pair[1], "options {}", pair[0]);
    }
}

#[test]
fn ordered_csp_preserves_custom_directive_order() {
    let value = V::from("'self'");
    let directives = [
        ("styleSrc", &value),
        ("defaultSrc", &value),
        ("imgSrc", &value),
    ];
    assert_eq!(
        serializeOrderedContentSecurityPolicy(false, directives).unwrap(),
        "style-src 'self';default-src 'self';img-src 'self'"
    );
}

#[test]
fn security_option_errors_and_integer_ages_match_nest() {
    for (key, input, expected) in [
        (
            "hsts",
            V::Bool(true),
            r#"unknown option "hsts" (helmet's legacy name, use "strictTransportSecurity")."#,
        ),
        (
            "xPoweredBy",
            V::Null,
            "xPoweredBy must be a boolean, received null.",
        ),
        (
            "strictTransportSecurity",
            obj([("age", V::Number(1.))]),
            r#"unknown option "strictTransportSecurity.age" (expected "includeSubDomains", "maxAge", "preload")."#,
        ),
        (
            "strictTransportSecurity",
            obj([("maxAge", V::Integer(-1))]),
            "strictTransportSecurity.maxAge must be a non-negative number of seconds, received -1.",
        ),
        (
            "strictTransportSecurity",
            obj([("preload", V::from("yes"))]),
            r#"strictTransportSecurity.preload must be a boolean, received "yes"."#,
        ),
        (
            "xFrameOptions",
            obj([("action", V::from("ALLOW"))]),
            r#"xFrameOptions.action must be one of "deny", "sameorigin", received "allow"."#,
        ),
        (
            "referrerPolicy",
            obj([("policy", V::Array(vec![]))]),
            "referrerPolicy.policy must be a token or a non-empty list.",
        ),
        (
            "referrerPolicy",
            obj([(
                "policy",
                V::Array(vec![V::from("origin"), V::from("origin")]),
            )]),
            r#"referrerPolicy.policy contains "origin" more than once."#,
        ),
    ] {
        let opts = [(key.into(), input)].into_iter().collect();
        assert_eq!(resolveSecurityHeaders(&opts).unwrap_err().0, expected);
    }
    for (age, expected) in [
        (V::Null, "31536000"),
        (V::Number(-0.), "0"),
        (V::Number(12.9), "12"),
        (V::Integer(17), "17"),
        (V::Unsigned(u64::MAX), "18446744073709551615"),
        (V::Number(1e21), "1e+21"),
    ] {
        let opts = [("strictTransportSecurity".into(), obj([("maxAge", age)]))]
            .into_iter()
            .collect();
        let headers: BTreeMap<_, _> = resolveSecurityHeaders(&opts)
            .unwrap()
            .headers
            .into_iter()
            .collect();
        assert_eq!(
            headers["Strict-Transport-Security"],
            format!("max-age={expected}; includeSubDomains")
        );
    }
}

#[test]
fn csp_reports_the_first_invalid_item_before_inspecting_later_values() {
    let bad = V::Array(vec![V::from("self"), V::Null]);
    let error = serializeOrderedContentSecurityPolicy(true, [("scriptSrc", &bad)]).unwrap_err();
    assert_eq!(
        error.to_string(),
        r#"Invalid security headers configuration: Content-Security-Policy directive "script-src" contains "self": keywords, nonces and hashes must be single-quoted (e.g. "'self'")."#
    );
    let options = [
        ("directives".into(), V::Null),
        ("useDefaults".into(), V::Null),
    ]
    .into_iter()
    .collect();
    assert_eq!(
        serializeContentSecurityPolicy(&options).unwrap_err().0,
        "contentSecurityPolicy.useDefaults must be a boolean."
    );
    let value = V::from("\u{feff}");
    assert!(
        serializeOrderedContentSecurityPolicy(true, [("scriptSrc", &value)])
            .unwrap_err()
            .0
            .contains("empty or non-string")
    );
}
