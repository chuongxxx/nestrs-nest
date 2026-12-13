use crate::{
    adapters::{AbstractHttpAdapter, HttpValue, MemoryHttpAdapter},
    exceptions::base_exception_filter::{BaseExceptionFilter, HttpError},
    router::router_execution_context::RouterExecutionContext,
};
use std::sync::Arc;
#[test]
fn exception_body_and_unknown_error_redaction() {
    let a = Arc::new(MemoryHttpAdapter);
    let f = BaseExceptionFilter::new(a.clone());
    let res = RouterExecutionContext::emptyResponse();
    f.catch(&HttpError::Unknown("secret database path".into()), &res)
        .unwrap();
    let r = res.lock().unwrap();
    assert_eq!(r.status, Some(500));
    let value = r.body.clone().unwrap().downcast::<HttpValue>().unwrap();
    assert_eq!(
        value.property("message"),
        Some(HttpValue::from("Internal server error"))
    );
    drop(r);
    let res = RouterExecutionContext::emptyResponse();
    f.catch(
        &HttpError::Http {
            status: 403,
            message: "secret".into(),
            expose: false,
        },
        &res,
    )
    .unwrap();
    let r = res.lock().unwrap();
    assert_eq!(r.status, Some(403));
    assert_eq!(
        r.body
            .clone()
            .unwrap()
            .downcast::<HttpValue>()
            .unwrap()
            .property("message"),
        Some(HttpValue::from("Forbidden"))
    );
    drop(r);
    let res = RouterExecutionContext::emptyResponse();
    a.reply(&res, Some(Arc::new(7usize)), Some(200)).unwrap();
    f.catch(&HttpError::new(400, "bad"), &res).unwrap();
    assert_eq!(res.lock().unwrap().status, Some(200));
}

#[test]
fn redacted_errors_match_node_status_codes_and_keep_empty_http_messages() {
    let filter = BaseExceptionFilter::new(Arc::new(MemoryHttpAdapter));
    let reasons = [
        (400, "Bad Request"),
        (401, "Unauthorized"),
        (402, "Payment Required"),
        (403, "Forbidden"),
        (404, "Not Found"),
        (405, "Method Not Allowed"),
        (406, "Not Acceptable"),
        (407, "Proxy Authentication Required"),
        (408, "Request Timeout"),
        (409, "Conflict"),
        (410, "Gone"),
        (411, "Length Required"),
        (412, "Precondition Failed"),
        (413, "Payload Too Large"),
        (414, "URI Too Long"),
        (415, "Unsupported Media Type"),
        (416, "Range Not Satisfiable"),
        (417, "Expectation Failed"),
        (418, "I'm a Teapot"),
        (421, "Misdirected Request"),
        (422, "Unprocessable Entity"),
        (423, "Locked"),
        (424, "Failed Dependency"),
        (425, "Too Early"),
        (426, "Upgrade Required"),
        (428, "Precondition Required"),
        (429, "Too Many Requests"),
        (431, "Request Header Fields Too Large"),
        (451, "Unavailable For Legal Reasons"),
        (500, "Internal Server Error"),
        (501, "Not Implemented"),
        (502, "Bad Gateway"),
        (503, "Service Unavailable"),
        (504, "Gateway Timeout"),
        (505, "HTTP Version Not Supported"),
        (506, "Variant Also Negotiates"),
        (507, "Insufficient Storage"),
        (508, "Loop Detected"),
        (509, "Bandwidth Limit Exceeded"),
        (510, "Not Extended"),
        (511, "Network Authentication Required"),
    ];
    for status in 400..600 {
        let error = HttpError::Http {
            status,
            message: String::new(),
            expose: false,
        };
        let response = RouterExecutionContext::emptyResponse();
        filter.catch(&error, &response).unwrap();
        let expected = reasons
            .iter()
            .find(|r| r.0 == status)
            .map_or("Internal server error", |r| r.1);
        let r = response.lock().unwrap();
        assert_eq!(r.status, Some(status));
        let body = r
            .body
            .as_ref()
            .unwrap()
            .downcast_ref::<HttpValue>()
            .unwrap();
        assert_eq!(
            body.property("message"),
            Some(HttpValue::from(expected)),
            "{status}"
        );
    }
}

#[test]
fn filter_uses_current_adapter_even_after_late_init_or_replacement() {
    let host = Arc::new(crate::helpers::http_adapter_host::HttpAdapterHost::new());
    let filter = BaseExceptionFilter::fromHost(host.clone());
    let res = RouterExecutionContext::emptyResponse();
    let error = HttpError::new(409, "stale");
    assert!(filter.catch(&error, &res).is_err());
    let adapter: Arc<dyn AbstractHttpAdapter> = Arc::new(MemoryHttpAdapter);
    host.set_httpAdapter(Arc::new(adapter));
    filter.catch(&error, &res).unwrap();
    assert_eq!(res.lock().unwrap().status, Some(409));
    host.set_httpAdapter(Arc::new(123usize));
    assert!(
        filter
            .catch(&error, &RouterExecutionContext::emptyResponse())
            .is_err()
    );
}

#[test]
fn plain_errors_require_integer_status_and_redact_hidden_messages() {
    use serde_json::json;
    let filter = BaseExceptionFilter::new(Arc::new(MemoryHttpAdapter));
    for (value, status, message) in [
        (json!({"statusCode":409,"message":"Conflict"}), 409, "Conflict"),
        (json!({"statusCode":400,"message":"","code":"FST_ERR_VALIDATION"}), 400, ""),
        (json!({"statusCode":403,"message":"secret","expose":false}), 403, "Forbidden"),
        (json!({"statusCode":"400","message":"bad"}), 500, "Internal server error"),
        (json!({"statusCode":400.1,"message":"bad"}), 500, "Internal server error"),
        (json!({"statusCode":400,"message":""}), 500, "Internal server error"),
    ] {
        let response = RouterExecutionContext::emptyResponse();
        filter.catchObject(&value, &response).unwrap();
        let response = response.lock().unwrap();
        assert_eq!(response.status, Some(status));
        assert_eq!(response.body.as_ref().unwrap().downcast_ref::<HttpValue>().unwrap().property("message"), Some(HttpValue::from(message)));
    }
}
