use crate::{
    adapters::{HttpRequest, MemoryHttpAdapter, ResponseRef},
    exceptions::{base_exception_filter::HttpError, exceptions_handler::ExceptionsHandler},
    router::{
        interfaces::exceptions_filter_interface::ExceptionFilterMetadata,
        router_execution_context::RouterExecutionContext, router_proxy::RouterProxy,
    },
    unit_tests::support::executor::block_on,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn observed_handler(
    request: Arc<HttpRequest>,
    response: ResponseRef,
    expected_error: HttpError,
) -> (Arc<ExceptionsHandler>, Arc<AtomicUsize>) {
    let seen = Arc::new(AtomicUsize::new(0));
    let visits = seen.clone();
    let mut handler = ExceptionsHandler::new(Arc::new(MemoryHttpAdapter));
    handler.setCustomFilters(vec![ExceptionFilterMetadata {
        statuses: vec![],
        func: Arc::new(move |error, req, res| {
            assert_eq!(error, expected_error);
            assert!(Arc::ptr_eq(&req, &request));
            assert!(Arc::ptr_eq(&res, &response));
            visits.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(false) })
        }),
    }]);
    (Arc::new(handler), seen)
}

#[test]
fn create_proxy_passes_immediate_and_deferred_errors_to_the_filter() {
    for deferred in [false, true] {
        let request = Arc::new(HttpRequest::new("GET", "/proxy"));
        let response = RouterExecutionContext::emptyResponse();
        let error = HttpError::new(409, "route failed").withCause("cause");
        let (handler, seen) = observed_handler(request.clone(), response.clone(), error.clone());
        let proxy = RouterProxy.createProxy(
            Arc::new(move |_, _| {
                let error = error.clone();
                Box::pin(async move {
                    if deferred {
                        tokio::task::yield_now().await;
                    }
                    Err(error)
                })
            }),
            handler,
        );
        assert_eq!(seen.load(Ordering::SeqCst), 0);
        block_on(proxy(request, response.clone())).unwrap();
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        assert_eq!(response.lock().unwrap().status, Some(409));
    }
}

#[test]
fn exception_layer_proxy_passes_the_original_error_and_filters_the_replacement() {
    for deferred in [false, true] {
        let request = Arc::new(HttpRequest::new("POST", "/proxy"));
        let response = RouterExecutionContext::emptyResponse();
        let original = HttpError::new(400, "original");
        let expected_original = original.clone();
        let replacement = HttpError::new(422, "mapped error");
        let (handler, seen) =
            observed_handler(request.clone(), response.clone(), replacement.clone());
        let proxy = RouterProxy.createExceptionLayerProxy(
            Arc::new(move |error, _, _| {
                assert_eq!(error, expected_original);
                let replacement = replacement.clone();
                Box::pin(async move {
                    if deferred {
                        tokio::task::yield_now().await;
                    }
                    Err(replacement)
                })
            }),
            handler,
        );
        assert_eq!(seen.load(Ordering::SeqCst), 0);
        block_on(proxy(original, request, response.clone())).unwrap();
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        assert_eq!(response.lock().unwrap().status, Some(422));
    }
}

#[test]
fn request_and_exception_proxy_forward_the_supplied_next() {
    let request = Arc::new(HttpRequest::new("GET", "/"));
    let response = RouterExecutionContext::emptyResponse();
    let count = Arc::new(AtomicUsize::new(0));
    let visits = count.clone();
    let next: crate::router::route_params_factory::NextCallback = Arc::new(move || {
        visits.fetch_add(1, Ordering::SeqCst);
    });
    let handler = Arc::new(ExceptionsHandler::new(Arc::new(MemoryHttpAdapter)));
    let normal = RouterProxy.createProxyWithNext(
        Arc::new(|_, _, next| {
            Box::pin(async move {
                next();
                Ok(())
            })
        }),
        handler.clone(),
    );
    let exception = RouterProxy.createExceptionLayerProxyWithNext(
        Arc::new(|_, _, _, next| {
            Box::pin(async move {
                next();
                Ok(())
            })
        }),
        handler,
    );
    block_on(normal(request.clone(), response.clone(), next.clone())).unwrap();
    block_on(exception(
        HttpError::new(400, "bad"),
        request,
        response,
        next,
    ))
    .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[test]
fn scoped_warning_is_emitted_at_registration_once_per_config() {
    use crate::injector::instance_wrapper::{
        InjectionToken, InstanceWrapper, InstanceWrapperMetadata,
    };
    use crate::router::router_exception_filters::RouterExceptionFilters;
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let sink: crate::errors::exception_handler::LogSink = Arc::new(move |msg| {
        assert!(msg.contains("APP_FILTER"));
        seen.fetch_add(1, Ordering::SeqCst);
    });
    for _ in 0..2 {
        let config = crate::ApplicationConfig::default();
        let filters = RouterExceptionFilters::new(&config, Some(&sink));
        filters.warnAboutScopedGlobalFilters();
        config.addGlobalRequestFilter(InstanceWrapper::new(InstanceWrapperMetadata::new(
            InjectionToken::named("F"),
            "F",
        )));
        filters.warnAboutScopedGlobalFilters();
        assert!(filters.getGlobalMetadata(None).is_empty());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
