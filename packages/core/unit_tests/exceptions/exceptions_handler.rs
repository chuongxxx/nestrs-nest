use crate::{
    adapters::{
        AbstractHttpAdapter, HttpRequest, HttpValue, MemoryHttpAdapter, ResponseRef, StreamFuture,
    },
    exceptions::{base_exception_filter::HttpError, exceptions_handler::ExceptionsHandler},
    injector::instance_wrapper::Instance,
    router::{
        interfaces::exceptions_filter_interface::ExceptionFilterMetadata,
        router_execution_context::RouterExecutionContext, streaming_body::Readable,
    },
    unit_tests::support::executor::block_on,
};
use std::sync::Arc;
#[test]
fn matching_filter_leaving_response_unanswered_falls_back_to_original_error() {
    let mut handler = ExceptionsHandler::new(Arc::new(MemoryHttpAdapter)).requireCommittedResponse();
    handler.setCustomFilters(vec![
        ExceptionFilterMetadata {
            statuses: vec![400],
            func: Arc::new(|_, _, _| Box::pin(async { Ok(false) })),
        },
        ExceptionFilterMetadata {
            statuses: vec![],
            func: Arc::new(|_, _, _| Box::pin(async { panic!("second filter must not run") })),
        },
    ]);
    let response = RouterExecutionContext::emptyResponse();
    block_on(handler.next(
        HttpError::new(400, "bad"),
        Arc::new(HttpRequest::new("GET", "/")),
        response.clone(),
    ))
    .unwrap();
    assert_eq!(response.lock().unwrap().status, Some(400));
}
#[test]
fn answered_filter_preserved_and_rejecting_filter_redacted() {
    let mut handler = ExceptionsHandler::new(Arc::new(MemoryHttpAdapter)).requireCommittedResponse();
    handler.setCustomFilters(vec![ExceptionFilterMetadata {
        statuses: vec![],
        func: Arc::new(|_, _, res| {
            Box::pin(async move {
                MemoryHttpAdapter.reply(
                    &res,
                    Some(Arc::new(HttpValue::from("custom"))),
                    Some(422),
                )?;
                Ok(false)
            })
        }),
    }]);
    let response = RouterExecutionContext::emptyResponse();
    block_on(handler.next(
        HttpError::new(400, "bad"),
        Arc::new(HttpRequest::new("GET", "/")),
        response.clone(),
    ))
    .unwrap();
    assert_eq!(response.lock().unwrap().status, Some(422));
    handler.setCustomFilters(vec![ExceptionFilterMetadata {
        statuses: vec![],
        func: Arc::new(|_, _, _| Box::pin(async { Err("filter failed".into()) })),
    }]);
    let response = RouterExecutionContext::emptyResponse();
    block_on(handler.next(
        HttpError::new(400, "bad"),
        Arc::new(HttpRequest::new("GET", "/")),
        response.clone(),
    ))
    .unwrap();
    let response = response.lock().unwrap();
    assert_eq!(response.status, Some(500));
    assert_eq!(
        response
            .body
            .as_ref()
            .unwrap()
            .downcast_ref::<HttpValue>()
            .unwrap()
            .property("message"),
        Some(HttpValue::from("Internal server error"))
    );
}
struct Reject400;
impl AbstractHttpAdapter for Reject400 {
    fn stream(&self, res: ResponseRef, body: Readable, status: Option<u16>) -> StreamFuture {
        MemoryHttpAdapter.stream(res, body, status)
    }
    fn reply(
        &self,
        res: &ResponseRef,
        body: Option<Instance>,
        status: Option<u16>,
    ) -> Result<(), String> {
        if status == Some(400) {
            Err("internal serialization error".into())
        } else {
            MemoryHttpAdapter.reply(res, body, status)
        }
    }
    fn status(&self, res: &ResponseRef, status: u16) -> Result<(), String> {
        MemoryHttpAdapter.status(res, status)
    }
    fn end(&self, res: &ResponseRef) -> Result<(), String> {
        MemoryHttpAdapter.end(res)
    }
    fn redirect(&self, res: &ResponseRef, status: u16, url: &str) -> Result<(), String> {
        MemoryHttpAdapter.redirect(res, status, url)
    }
    fn setHeader(&self, res: &ResponseRef, n: &str, v: &str) -> Result<(), String> {
        MemoryHttpAdapter.setHeader(res, n, v)
    }
    fn appendHeader(&self, res: &ResponseRef, n: &str, v: &str) -> Result<(), String> {
        MemoryHttpAdapter.appendHeader(res, n, v)
    }
    fn isHeadersSent(&self, res: &ResponseRef) -> bool {
        MemoryHttpAdapter.isHeadersSent(res)
    }
}
#[test]
fn fallback_serialization_error_is_redacted_and_returns_500() {
    let mut handler = ExceptionsHandler::new(Arc::new(Reject400));
    handler.setCustomFilters(vec![ExceptionFilterMetadata {
        statuses: vec![],
        func: Arc::new(|_, _, _| Box::pin(async { Ok(false) })),
    }]);
    let response = RouterExecutionContext::emptyResponse();
    block_on(handler.next(
        HttpError::new(400, "bad"),
        Arc::new(HttpRequest::new("GET", "/")),
        response.clone(),
    ))
    .unwrap();
    let response = response.lock().unwrap();
    assert_eq!(response.status, Some(500));
    assert_eq!(
        response
            .body
            .as_ref()
            .unwrap()
            .downcast_ref::<HttpValue>()
            .unwrap()
            .property("message"),
        Some(HttpValue::from("Internal server error"))
    );
}

#[test]
fn claimed_success_without_committed_response_still_sends_original_exception() {
    let mut handler = ExceptionsHandler::new(Arc::new(MemoryHttpAdapter)).requireCommittedResponse();
    handler.setCustomFilters(vec![ExceptionFilterMetadata {
        statuses: vec![],
        func: Arc::new(|_, _, _| Box::pin(async { Ok(true) })),
    }]);
    let response = RouterExecutionContext::emptyResponse();
    block_on(handler.next(
        HttpError::new(418, "original"),
        Arc::new(HttpRequest::new("GET", "/")),
        response.clone(),
    ))
    .unwrap();
    assert_eq!(response.lock().unwrap().status, Some(418));
    assert!(response.lock().unwrap().sent);
}
#[test]
fn exception_filter_panic_is_redacted_and_does_not_escape_boundary() {
    for synchronous in [true, false] {
        let mut handler = ExceptionsHandler::new(Arc::new(MemoryHttpAdapter)).requireCommittedResponse();
        handler.setCustomFilters(vec![ExceptionFilterMetadata {
            statuses: vec![],
            func: Arc::new(move |_, _, _| {
                if synchronous {
                    panic!("sensitive callback")
                }
                Box::pin(async { panic!("sensitive future") })
            }),
        }]);
        let response = RouterExecutionContext::emptyResponse();
        block_on(handler.next(
            HttpError::new(400, "original"),
            Arc::new(HttpRequest::new("GET", "/")),
            response.clone(),
        ))
        .unwrap();
        let response = response.lock().unwrap();
        assert_eq!(response.status, Some(500));
        assert_eq!(
            response
                .body
                .as_ref()
                .unwrap()
                .downcast_ref::<HttpValue>()
                .unwrap()
                .property("message"),
            Some(HttpValue::from("Internal server error"))
        );
    }
}

#[test]
fn nest_filter_fallback_only_for_foreign_results() {
    let mut handler = ExceptionsHandler::new(Arc::new(MemoryHttpAdapter));
    for result in [Ok(true), Ok(false), Err(String::from("rejected"))] {
        let expected = result.clone();
        handler.setCustomFilters(vec![ExceptionFilterMetadata {
            statuses: vec![],
            func: Arc::new(move |_, _, _| Box::pin(std::future::ready(result.clone()))),
        }]);
        let response = RouterExecutionContext::emptyResponse();
        let outcome = block_on(handler.next(
            HttpError::new(400, "bad"),
            Arc::new(HttpRequest::new("GET", "/")),
            response.clone(),
        ));
        assert_eq!(
            response.lock().unwrap().status,
            (expected == Ok(false)).then_some(400)
        );
        assert_eq!(outcome, expected.map(|_| ()));
    }
}

#[test]
fn router_filters_prefer_method_then_class_then_global() {
    let filter = |statuses, code| ExceptionFilterMetadata {
        statuses,
        func: Arc::new(move |_, _, res| {
            Box::pin(async move {
                MemoryHttpAdapter.reply(&res, None, Some(code))?;
                Ok(true)
            })
        }),
    };
    let handler = crate::router::router_exception_filters::RouterExceptionFilters.create(
        Arc::new(MemoryHttpAdapter),
        &[filter(vec![], 401)],
        &[filter(vec![400, 409], 402)],
        &[filter(vec![409], 403)],
    );
    for (input, expected) in [(409, 403), (400, 402), (500, 401)] {
        let response = RouterExecutionContext::emptyResponse();
        block_on(handler.next(
            HttpError::new(input, "input"),
            Arc::new(HttpRequest::new("GET", "/")),
            response.clone(),
        ))
        .unwrap();
        assert_eq!(response.lock().unwrap().status, Some(expected));
    }
}
