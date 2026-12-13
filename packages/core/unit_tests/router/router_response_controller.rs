use crate::{
    NativeResultStream,
    adapters::{AbstractHttpAdapter, HttpRequest, MemoryHttpAdapter},
    router::{
        router_execution_context::RouterExecutionContext,
        router_response_controller::{CustomHeader, RedirectResponse, RouterResponseController},
    },
    unit_tests::support::executor::block_on,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
#[test]
fn redirect_status_and_headers() {
    let adapter = Arc::new(MemoryHttpAdapter);
    let c = RouterResponseController::new(adapter.clone());
    let res = RouterExecutionContext::emptyResponse();
    assert_eq!(c.getStatusByMethod("POST"), 201);
    assert_eq!(c.getStatusByMethod("GET"), 200);
    c.setHeaders(
        &res,
        &[CustomHeader {
            name: "X-Test".into(),
            value: Arc::new(|| "ok".into()),
        }],
    )
    .unwrap();
    block_on(c.redirect(
        Some(RedirectResponse {
            url: "/actual".into(),
            statusCode: Some(307),
        }),
        &res,
        RedirectResponse {
            url: "/default".into(),
            statusCode: None,
        },
    ))
    .unwrap();
    let r = res.lock().unwrap();
    assert_eq!(r.status, Some(307));
    assert_eq!(r.headers["location"], vec!["/actual"]);
    assert_eq!(r.headers["x-test"], vec!["ok"]);
    drop(r);
    let res = RouterExecutionContext::emptyResponse();
    assert!(adapter.setHeader(&res, "x-test", "bad\r\nheader").is_err());
}

#[test]
fn sse_does_not_subscribe_after_disconnect() {
    let controller = RouterResponseController::new(Arc::new(MemoryHttpAdapter));
    let response = RouterExecutionContext::emptyResponse();
    let request = HttpRequest::new("GET", "/events");
    drop(request.lifetime());

    let subscriptions = Arc::new(AtomicUsize::new(0));
    let count = subscriptions.clone();
    let stream = Arc::new(NativeResultStream::from_factory(move || {
        count.fetch_add(1, Ordering::Relaxed);
        futures_util::stream::empty()
    }));
    block_on(controller.sseValueWithLimitTyped(stream.clone(), &response, &request, None, None))
        .unwrap();
    assert_eq!(subscriptions.load(Ordering::Relaxed), 0);
    assert!(!MemoryHttpAdapter.isHeadersSent(&response));
    assert!(response.lock().unwrap().headers.is_empty());

    let request = HttpRequest::new("GET", "/events");
    let response = RouterExecutionContext::emptyResponse();
    block_on(controller.sseValueWithLimitTyped(stream, &response, &request, None, None)).unwrap();
    assert_eq!(subscriptions.load(Ordering::Relaxed), 1);
    assert!(MemoryHttpAdapter.isHeadersSent(&response));
}

#[test]
fn sse_disconnect_during_subscription_takes_precedence_over_stream_error() {
    let controller = RouterResponseController::new(Arc::new(MemoryHttpAdapter));
    let response = RouterExecutionContext::emptyResponse();
    let request = HttpRequest::new("GET", "/events");
    let lifetime = Mutex::new(Some(request.lifetime()));
    let stream = NativeResultStream::from_factory(move || {
        drop(lifetime.lock().unwrap().take());
        futures_util::stream::iter([Err("stream failed after disconnect".into())])
    });

    block_on(controller.sseValueWithLimitTyped(Arc::new(stream), &response, &request, None, None))
        .unwrap();
    assert!(request.cancellation().isCancelled());
    assert!(!MemoryHttpAdapter.isHeadersSent(&response));
    assert!(response.lock().unwrap().headers.is_empty());
}

#[test]
fn sse_uses_late_status_and_upstream_protocol_headers() {
    use std::collections::BTreeMap;
    let cases: Vec<(u8, u16, BTreeMap<String, String>)> =
        serde_json::from_str(include_str!("sse-headers-v12.6.3.json")).unwrap();
    for (major, code, headers) in cases {
        let request = HttpRequest::new("GET", "/events");
        let tunes = Arc::new(AtomicUsize::new(0));
        let calls = tunes.clone();
        request
            .extensions
            .insert(crate::router::router_response_controller::SseSocketSetup(
                Arc::new(move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }),
            ));
        request.extensions.insert(if major == 2 {
            hyper::Version::HTTP_2
        } else {
            hyper::Version::HTTP_11
        });
        let response = RouterExecutionContext::emptyResponse();
        let late = response.clone();
        let stream = NativeResultStream::from_factory(move || {
            let mut state = late.lock().unwrap();
            state.status = Some(202);
            for (key, v) in [
                ("Content-TYPE", "old"),
                ("cache-Control", "old"),
                ("x-extra", "late"),
            ] {
                state.headers.insert(key.into(), vec![v.into()]);
            }
            futures_util::stream::empty()
        });
        let controller = RouterResponseController::new(Arc::new(MemoryHttpAdapter));
        block_on(controller.sseValue(Arc::new(stream), &response, &request, Some(200))).unwrap();
        let state = response.lock().unwrap();
        assert_eq!(tunes.load(Ordering::SeqCst), usize::from(major == 1));
        assert_eq!(state.status, Some(code));
        assert_eq!(
            state.headers,
            headers
                .into_iter()
                .map(|(k, v)| (k.to_ascii_lowercase(), vec![v]))
                .collect()
        );
    }
}

#[test]
fn render_and_transform_consume_only_the_last_handler_emission() {
    use crate::injector::instance_wrapper::Instance;
    let controller = RouterResponseController::new(Arc::new(MemoryHttpAdapter));
    let values = || {
        NativeResultStream::new(futures_util::stream::iter([
            Ok(Arc::new(1usize) as Instance),
            Ok(Arc::new(2usize) as Instance),
        ]))
    };
    let last = block_on(controller.transformToResult(values())).unwrap();
    assert_eq!(*last.downcast_ref::<usize>().unwrap(), 2);
    let empty = NativeResultStream::new(futures_util::stream::empty());
    assert!(block_on(controller.transformToResult(empty)).is_err());
    let plain: Instance = Arc::new(4usize);
    assert!(Arc::ptr_eq(
        &plain,
        &block_on(controller.transformToResult(plain.clone())).unwrap()
    ));
    let response = RouterExecutionContext::emptyResponse();
    block_on(controller.render(
        Arc::new(|_, value| {
            Box::pin(async move {
                assert_eq!(value.downcast_ref::<usize>(), Some(&2));
                Ok("rendered".to_owned())
            })
        }),
        "template",
        Arc::new(values()),
        &response,
        200,
    ))
    .unwrap();
    assert!(MemoryHttpAdapter.isHeadersSent(&response));
}

#[test]
fn sse_respects_client_and_server_close_and_http10() {
    let controller = RouterResponseController::new(Arc::new(MemoryHttpAdapter));
    for (version, client, server, expected) in [
        (
            hyper::Version::HTTP_11,
            "other, Close",
            "keep-alive",
            Some("close"),
        ),
        (
            hyper::Version::HTTP_11,
            "keep-alive",
            "close",
            Some("close"),
        ),
        (hyper::Version::HTTP_10, "", "", None),
        (
            hyper::Version::HTTP_10,
            "keep-alive",
            "",
            Some("keep-alive"),
        ),
        (hyper::Version::HTTP_2, "", "keep-alive", None),
    ] {
        let mut req = HttpRequest::new("GET", "/");
        req.extensions.insert(version);
        if !client.is_empty() {
            req.setHeader("connection", client);
        }
        let res = RouterExecutionContext::emptyResponse();
        if !server.is_empty() {
            MemoryHttpAdapter
                .setHeader(&res, "connection", server)
                .unwrap();
        }
        let source = NativeResultStream::new(futures_util::stream::empty());
        block_on(controller.sseValue(Arc::new(source), &res, &req, None)).unwrap();
        assert_eq!(
            MemoryHttpAdapter.getHeader(&res, "connection"),
            expected.map(|s| vec![s.to_owned()])
        );
    }
}

#[test]
fn close_source_prefers_socket_can_unsubscribe_and_falls_back_to_response() {
    use crate::router::router_response_controller::{onceClosed, pickCloseSource};
    let a = HttpRequest::new("GET", "/one");
    let b = HttpRequest::new("GET", "/two");
    let source = pickCloseSource(Some(&a.cancellation()), Some(&b.cancellation())).unwrap();
    let fallback = pickCloseSource(None, Some(&b.cancellation())).unwrap();
    assert!(pickCloseSource(None, None).is_none());
    let calls = Arc::new(AtomicUsize::new(0));
    let first = calls.clone();
    let _one = onceClosed(&source, move || {
        first.fetch_add(1, Ordering::SeqCst);
    });
    let removed = calls.clone();
    drop(onceClosed(&source, move || {
        removed.fetch_add(100, Ordering::SeqCst);
    }));
    drop(b.lifetime());
    assert!(fallback.isCancelled());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(a.lifetime());
    drop(a.lifetime());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let late = calls.clone();
    let _late = onceClosed(&source, move || {
        late.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn ordered_stream_yields_after_1024_ready_chunks() {
    use crate::router::streaming_body::{StreamingBody, openStreamingBody, toReadable};
    use std::future::Future;
    let body = StreamingBody::fromValues(vec![crate::adapters::HttpValue::from("x"); 1024]);
    let mut reader = toReadable(openStreamingBody(&body).unwrap(), vec![0]);
    block_on(async {
        assert_eq!(reader.next().await.unwrap().unwrap(), [0]);
        for _ in 1..1024 {
            assert_eq!(reader.next().await.unwrap().unwrap(), b"x");
        }
        let mut last = Box::pin(reader.next());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(last.as_mut().poll(&mut cx).is_pending());
        assert_eq!(last.await.unwrap().unwrap(), b"x");
    });
}

#[test]
fn shared_connection_close_reaches_only_live_request_signals() {
    use crate::router::router_response_controller::{ConnectionClose, requestClose};
    let socket = HttpRequest::new("GET", "/");
    let a = HttpRequest::new("GET", "/a");
    let b = HttpRequest::new("GET", "/b");
    for req in [&a, &b] {
        req.extensions
            .insert(ConnectionClose(socket.cancellation()));
    }
    let (first, second) = (requestClose(&a), requestClose(&b));
    drop(a.lifetime());
    assert!(first.isCancelled());
    assert!(!second.isCancelled());
    drop(socket.lifetime());
    assert!(second.isCancelled());
    assert!(requestClose(&b).isCancelled());
}

#[test]
fn redirect_overrides_are_independent_and_headers_resolve_per_response() {
    use crate::adapters::HttpValue;
    let c = RouterResponseController::new(Arc::new(MemoryHttpAdapter));
    let counter = Arc::new(AtomicUsize::new(0));
    let next = counter.clone();
    let headers = [CustomHeader {
        name: "X-Id".into(),
        value: Arc::new(move || next.fetch_add(1, Ordering::SeqCst).to_string()),
    }];
    for (i, (url, status, expected_url, expected_status)) in [
        ("", Some(307), "/fallback", 307),
        ("/custom", None, "/custom", 301),
        ("", Some(0), "/fallback", 301),
    ]
    .into_iter()
    .enumerate()
    {
        let response = RouterExecutionContext::emptyResponse();
        c.setHeaders(&response, &headers).unwrap();
        block_on(c.redirect(
            Some(RedirectResponse {
                url: url.into(),
                statusCode: status,
            }),
            &response,
            RedirectResponse {
                url: "/fallback".into(),
                statusCode: Some(301),
            },
        ))
        .unwrap();
        let r = response.lock().unwrap();
        assert_eq!(r.status, Some(expected_status));
        assert_eq!(r.headers["x-id"], [i.to_string()]);
        assert_eq!(r.headers["location"], [expected_url]);
    }
    let response = RouterExecutionContext::emptyResponse();
    c.setStatus(&response, 202).unwrap();
    block_on(c.apply(Some(Arc::new(HttpValue::from("ok"))), &response, None)).unwrap();
    let r = response.lock().unwrap();
    assert_eq!(r.status, Some(202));
    assert_eq!(
        r.body.as_ref().unwrap().downcast_ref::<HttpValue>(),
        Some(&HttpValue::from("ok"))
    );
}
