use crate::{
    adapters::{AbstractHttpAdapter, HttpRequest, HttpValue, MemoryHttpAdapter},
    injector::instance_wrapper::{ContextId, Instance},
    pipes::{params_token_factory::RouteParamtypes as P, pipes_consumer::PipeTransform},
    router::{
        rejected_by_pipes::isRejectedByPipes,
        router_execution_context::{HandlerMetadata, ParamProperties, RouterExecutionContext},
        router_response_controller::RedirectResponse,
        streaming_body::{StreamingBody, isStreamingBodyConsumed},
    },
    unit_tests::support::executor::block_on,
};
use std::{
    future::poll_fn,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Poll,
};
fn parameter(
    index: usize,
    kind: P,
    key: Option<&str>,
    pipes: Vec<PipeTransform>,
) -> ParamProperties {
    ParamProperties {
        index,
        kind,
        data: key.map(str::to_owned),
        metatype: None,
        schema: None,
        pipes,
    }
}
fn append(suffix: &'static str) -> PipeTransform {
    Arc::new(move |value, _| {
        Box::pin(async move {
            let Some(HttpValue::String(s)) = value.downcast_ref::<HttpValue>() else {
                return Err("not string".into());
            };
            Ok(Arc::new(HttpValue::String(format!("{s}{suffix}"))) as Instance)
        })
    })
}
#[test]
fn independent_parameter_pipes_overlap_and_preserve_index_and_chain_order() {
    let started = Arc::new(AtomicUsize::new(0));
    let shared = started.clone();
    let rendezvous: PipeTransform = Arc::new(move |value, _| {
        let shared = shared.clone();
        Box::pin(async move {
            shared.fetch_add(1, Ordering::SeqCst);
            poll_fn(|cx| {
                if shared.load(Ordering::SeqCst) == 2 {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            Ok(value)
        })
    });
    let mut meta = HandlerMetadata::new(
        "hello",
        Arc::new(|_, _, _, args| {
            Box::pin(async move {
                let args = args
                    .iter()
                    .map(|v| v.downcast_ref::<HttpValue>().unwrap().clone())
                    .collect();
                Ok(Arc::new(HttpValue::Array(args)) as Instance)
            })
        }),
    );
    // Descriptors need not appear in parameter-index order.
    meta.params = vec![
        parameter(
            1,
            P::Query,
            Some("b"),
            vec![rendezvous.clone(), append("-b")],
        ),
        parameter(0, P::Query, Some("a"), vec![rendezvous, append("-a")]),
    ];
    meta.pipes = vec![append("-global")];
    let mut req = HttpRequest::new("GET", "/");
    req.query.insert("a".into(), HttpValue::from("A"));
    req.query.insert("b".into(), HttpValue::from("B"));
    let res = RouterExecutionContext::emptyResponse();
    block_on(
        RouterExecutionContext::new(Arc::new(MemoryHttpAdapter)).create(
            Arc::new(meta),
            Arc::new(req),
            res.clone(),
            ContextId::new(),
        ),
    )
    .unwrap();
    assert_eq!(started.load(Ordering::SeqCst), 2);
    assert_eq!(
        res.lock()
            .unwrap()
            .body
            .as_ref()
            .unwrap()
            .downcast_ref::<HttpValue>(),
        Some(&HttpValue::Array(vec![
            HttpValue::from("A-global-a"),
            HttpValue::from("B-global-b")
        ]))
    );
}
struct CancelMark(Arc<AtomicBool>);
impl Drop for CancelMark {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}
#[test]
fn rejected_pipe_cancels_pending_sibling_without_invoking_handler() {
    let started = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let s = started.clone();
    let c = cancelled.clone();
    let hanging: PipeTransform = Arc::new(move |_, _| {
        let s = s.clone();
        let c = c.clone();
        Box::pin(async move {
            let _guard = CancelMark(c);
            s.store(true, Ordering::SeqCst);
            std::future::pending::<Result<Instance, String>>().await
        })
    });
    let failing: PipeTransform = Arc::new(move |_, _| {
        let started = started.clone();
        Box::pin(async move {
            poll_fn(|cx| {
                if started.load(Ordering::SeqCst) {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            Err("invalid parameter".into())
        })
    });
    let mut meta = HandlerMetadata::new(
        "handler",
        Arc::new(|_, _, _, _| Box::pin(async { panic!("handler must not run") })),
    );
    meta.params = vec![
        parameter(0, P::Body, None, vec![hanging]),
        parameter(1, P::Query, None, vec![failing]),
    ];
    let req = Arc::new(HttpRequest::new("POST", "/"));
    let res = RouterExecutionContext::emptyResponse();
    let error = block_on(
        RouterExecutionContext::new(Arc::new(MemoryHttpAdapter)).create(
            Arc::new(meta),
            req.clone(),
            res.clone(),
            ContextId::new(),
        ),
    )
    .unwrap_err();
    assert!(
        matches!(error,crate::exceptions::base_exception_filter::HttpError::Unknown(ref s) if s=="invalid parameter")
    );
    assert!(cancelled.load(Ordering::SeqCst));
    assert!(isRejectedByPipes(Some(&req.rejected)));
    assert!(!res.lock().unwrap().sent);
}
#[test]
fn custom_factory_returning_native_response_bypasses_input_pipes() {
    let res = RouterExecutionContext::emptyResponse();
    let expected: Instance = res.clone();
    let mut meta = HandlerMetadata::new(
        "custom",
        Arc::new(move |_, _, _, args| {
            let expected = expected.clone();
            Box::pin(async move {
                assert!(Arc::ptr_eq(&expected, &args[0]));
                Ok(Arc::new(HttpValue::from("ok")) as Instance)
            })
        }),
    );
    meta.params = vec![parameter(0, P::Custom, None, vec![])];
    let capture: Instance = res.clone();
    meta.customParams.insert(
        0,
        Arc::new(move |_, _| {
            let capture = capture.clone();
            Box::pin(async move { Ok(capture) })
        }),
    );
    meta.pipes.push(Arc::new(|_, _| {
        Box::pin(async { panic!("response handle is not a pipe input") })
    }));
    block_on(
        RouterExecutionContext::new(Arc::new(MemoryHttpAdapter)).create(
            Arc::new(meta),
            Arc::new(HttpRequest::new("GET", "/")),
            res.clone(),
            ContextId::new(),
        ),
    )
    .unwrap();
    assert!(res.lock().unwrap().sent);
}
#[test]
fn unused_streams_cancel_even_if_another_owner_retains_the_body() {
    for manual in [false, true] {
        let stream = Arc::new(StreamingBody::fromValues(vec![HttpValue::from("unused")]));
        let held = stream.clone();
        let mut meta = HandlerMetadata::new(
            "ignored",
            Arc::new(move |_, res, _, _| {
                let held = held.clone();
                Box::pin(async move {
                    if manual {
                        MemoryHttpAdapter.reply(
                            &res,
                            Some(Arc::new(HttpValue::from("manual"))),
                            Some(200),
                        )?;
                    }
                    Ok(held as Instance)
                })
            }),
        );
        if manual {
            meta.responseHandled = true;
        } else {
            meta.redirect = Some(RedirectResponse {
                url: "/elsewhere".into(),
                statusCode: None,
            });
        }
        let res = RouterExecutionContext::emptyResponse();
        block_on(
            RouterExecutionContext::new(Arc::new(MemoryHttpAdapter)).create(
                Arc::new(meta),
                Arc::new(HttpRequest::new("GET", "/")),
                res.clone(),
                ContextId::new(),
            ),
        )
        .unwrap();
        assert!(isStreamingBodyConsumed(&stream));
        assert_eq!(
            res.lock().unwrap().status,
            Some(if manual { 200 } else { 302 })
        );
    }
}
#[test]
fn metadata_reflection_and_duplicate_indices_validation() {
    let mut meta = HandlerMetadata::new(
        "metadata",
        Arc::new(|_, _, _, _| Box::pin(async { Ok(Arc::new(HttpValue::Null) as Instance) })),
    );
    meta.status = Some(202);
    meta.sse = true;
    assert_eq!(
        RouterExecutionContext::reflectHttpStatusCode(&meta),
        Some(202)
    );
    assert!(RouterExecutionContext::reflectSse(&meta));
    assert!(RouterExecutionContext::reflectResponseHeaders(&meta).is_empty());
    meta.params = vec![
        parameter(0, P::Body, None, vec![]),
        parameter(0, P::Query, None, vec![]),
    ];
    assert!(RouterExecutionContext::validateMetadata(&meta).is_err());
}

#[tokio::test]
async fn rejected_pipe_allows_other_parameter_to_finish_on_executor() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let done = Arc::new(tokio::sync::Notify::new());
    let (g, d) = (gate.clone(), done.clone());
    let later: PipeTransform = Arc::new(move |value, _| {
        let (g, d) = (g.clone(), d.clone());
        Box::pin(async move {
            g.notified().await;
            d.notify_one();
            Ok(value)
        })
    });
    let reject: PipeTransform = Arc::new(|_, _| Box::pin(async { Err("first".into()) }));
    let mut meta = HandlerMetadata::new(
        "handler",
        Arc::new(|_, _, _, _| Box::pin(async { panic!("unexpected invocation") })),
    );
    meta.params = vec![
        parameter(0, P::Query, None, vec![later]),
        parameter(1, P::Body, None, vec![reject]),
    ];
    let result = RouterExecutionContext::new(Arc::new(MemoryHttpAdapter))
        .create(
            Arc::new(meta),
            Arc::new(HttpRequest::new("POST", "/")),
            RouterExecutionContext::emptyResponse(),
            ContextId::new(),
        )
        .await;
    assert!(result.is_err());
    gate.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(3), done.notified())
        .await
        .unwrap();
}

#[test]
fn metadata_keys_retain_requested_order_and_reject_missing_parameters() {
    let mut meta = HandlerMetadata::new(
        "handler",
        Arc::new(|_, _, _, _| Box::pin(async { unreachable!() })),
    );
    meta.params = vec![
        parameter(2, P::Body, None, vec![]),
        parameter(0, P::Query, None, vec![]),
    ];
    let fields = RouterExecutionContext::exchangeKeysForValues(&[0, 2], &meta).unwrap();
    assert_eq!(fields.iter().map(|p| p.index).collect::<Vec<_>>(), [0, 2]);
    assert!(RouterExecutionContext::exchangeKeysForValues(&[1], &meta).is_err());
    meta.sse = true;
    meta.sseMaxPendingDataLength = Some(0);
    assert_eq!(RouterExecutionContext::reflectSseOptions(&meta), Some(0));
    let route =
        crate::router::interfaces::resolved_route_interface::ResolvedRoute::new("GET", "/", meta)
            .unwrap();
    assert!(Arc::ptr_eq(
        &route.handler,
        &RouterExecutionContext::getMetadata(&route)
    ));
}
