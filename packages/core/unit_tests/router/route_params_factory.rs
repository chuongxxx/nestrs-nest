use crate::{
    adapters::{HttpRequest, HttpValue},
    pipes::params_token_factory::RouteParamtypes as P,
    router::{
        route_params_factory::{NextCallback, RouteParamsFactory},
        router_execution_context::RouterExecutionContext,
    },
};
use std::sync::Arc;
#[test]
fn body_properties_headers_cookies_and_raw() {
    let mut req = HttpRequest::new("post", "/");
    req.body = HttpValue::Bytes(vec![7, 8]);
    req.rawBody = vec![7, 8];
    req.setHeader("X-TEST", "value");
    req.setHeader("cookie", "a=1; a=2; b=hello%20world");
    let req = Arc::new(req);
    let res = RouterExecutionContext::emptyResponse();
    let next: NextCallback = Arc::new(|| {});
    let get = |kind, data| {
        (*RouteParamsFactory
            .exchangeKeyForValue(kind, data, &req, &res, &next)
            .unwrap()
            .downcast::<HttpValue>()
            .unwrap())
        .clone()
    };
    assert_eq!(get(P::Body, Some("parent")), HttpValue::Null);
    assert_eq!(get(P::Body, Some("1")), HttpValue::Number(8.0));
    assert_eq!(get(P::Headers, Some("X-Test")), HttpValue::from("value"));
    assert_eq!(get(P::Cookies, Some("a")), HttpValue::from("1"));
    assert_eq!(get(P::Cookies, Some("b")), HttpValue::from("hello world"));
    assert_eq!(get(P::RawBody, None), HttpValue::Bytes(vec![7, 8]));
}

#[test]
fn upload_property_and_all_files_follow_nest_with_app_cookie_signer() {
    use crate::helpers::cookies::cookie_signer::CookieSigner;
    use crate::router::interfaces::route_params_factory_interface::IRouteParamsFactory;
    let config = Arc::new(crate::ApplicationConfig::default());
    let factory = RouteParamsFactory::new(Some(config.clone()));
    let factory: &dyn IRouteParamsFactory = &factory;
    let signer = Arc::new(CookieSigner::new("secret").unwrap());
    let mut req = HttpRequest::new("POST", "/");
    req.setHeader("cookie", format!("uid={}", signer.sign("42").unwrap()));
    config.setCookieSigner(Some(signer));
    req.file = Some(HttpValue::from("one"));
    req.uploadProperties
        .insert("cover".into(), HttpValue::from("custom"));
    let files = HttpValue::Array(vec![HttpValue::Object(
        [("fieldname".into(), HttpValue::from("avatar"))].into(),
    )]);
    req.files = Some(files.clone());
    let req = Arc::new(req);
    let res = RouterExecutionContext::emptyResponse();
    let next: NextCallback = Arc::new(|| {});
    let get = |kind, data| {
        (*factory
            .exchangeKeyForValue(kind, Some(data), &req, &res, &next)
            .unwrap()
            .downcast::<HttpValue>()
            .unwrap())
        .clone()
    };
    assert_eq!(get(P::File, ""), HttpValue::from("one"));
    assert_eq!(get(P::File, "cover"), HttpValue::from("custom"));
    assert_eq!(get(P::File, "avatar"), HttpValue::Null);
    assert_eq!(get(P::Files, "unknown"), files);
    assert_eq!(get(P::SignedCookies, "uid"), HttpValue::from("42"));
}

#[test]
fn class_body_own_values_mask_inherited_values_and_utf16_indices_are_exact() {
    use crate::router::route_params_factory::{BodyProperty, BodyPrototype, getBodyProperty};
    let mut req = HttpRequest::new("POST", "/test");
    req.extensions.insert(BodyPrototype(
        [("name".into(), HttpValue::from("inherited"))].into(),
    ));
    req.body = HttpValue::Object(Default::default());
    assert_eq!(
        getBodyProperty(&req, "name"),
        Some(BodyProperty::Value(HttpValue::from("inherited")))
    );
    req.body = HttpValue::Object([("name".into(), HttpValue::Null)].into());
    assert_eq!(
        getBodyProperty(&req, "name"),
        Some(BodyProperty::Value(HttpValue::Null))
    );
    req.body = HttpValue::from("🦀");
    assert!(getBodyProperty(&req, "name").is_none());
    assert_eq!(
        getBodyProperty(&req, "0"),
        Some(BodyProperty::CodeUnit(0xd83e))
    );
    assert_eq!(
        getBodyProperty(&req, "1"),
        Some(BodyProperty::CodeUnit(0xdd80))
    );
    let next: NextCallback = Arc::new(|| {});
    let result = RouteParamsFactory
        .exchangeKeyForValue(
            P::File,
            Some("url"),
            &Arc::new(req),
            &RouterExecutionContext::emptyResponse(),
            &next,
        )
        .unwrap();
    assert_eq!(
        result.downcast_ref::<HttpValue>(),
        Some(&HttpValue::from("/test"))
    );
}

#[test]
fn unbound_request_placeholder_does_not_fabricate_a_request() {
    assert!(crate::router::request::request_providers::noop().is_none());
}
