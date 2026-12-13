use crate::{
    injector::instance_wrapper::Instance, interceptors::interceptors_consumer::*,
    unit_tests::support::executor::block_on,
};
use std::sync::{Arc, Mutex};
#[test]
fn nested_interceptors_execute_in_reverse_on_response() {
    let order = Arc::new(Mutex::new(vec![]));
    let interceptors: Vec<NestInterceptor> = (0..2)
        .map(|i| {
            let order = order.clone();
            Arc::new(
                move |_: crate::helpers::execution_context_host::ExecutionContextHost,
                      next: CallHandler| {
                    let order = order.clone();
                    Box::pin(async move {
                        order.lock().unwrap().push(i);
                        let result = next().await?;
                        order.lock().unwrap().push(i + 3);
                        Ok(Arc::new(*result.downcast::<i32>().unwrap() + 1) as Instance)
                    }) as InterceptorFuture
                },
            ) as NestInterceptor
        })
        .collect();
    let o = order.clone();
    let next: CallHandler = Arc::new(move || {
        let o = o.clone();
        Box::pin(async move {
            o.lock().unwrap().push(2);
            Ok(Arc::new(10i32) as Instance)
        })
    });
    let result =
        block_on(InterceptorsConsumer.intercept(interceptors, vec![], None, None, next, None))
            .unwrap();
    assert_eq!(*result.downcast::<i32>().unwrap(), 12);
    assert_eq!(*order.lock().unwrap(), [0, 1, 2, 4, 3]);
}
#[test]
fn interceptor_can_short_circuit_handler() {
    let short: NestInterceptor =
        Arc::new(|_, _| Box::pin(async { Ok(Arc::new(9i32) as Instance) }));
    let next: CallHandler = Arc::new(|| panic!("must not execute"));
    assert_eq!(
        *block_on(InterceptorsConsumer.intercept(vec![short], vec![], None, None, next, None))
            .unwrap()
            .downcast::<i32>()
            .unwrap(),
        9
    );
}

#[test]
fn unpolled_next_is_not_invoked_even_to_construct_future() {
    let skip: NestInterceptor = Arc::new(|_, next| {
        drop(next());
        Box::pin(async { Ok(Arc::new(7i32) as Instance) })
    });
    let next: CallHandler = Arc::new(|| panic!("eager handler construction"));
    let result = block_on(InterceptorsConsumer.intercept(
        vec![skip],
        vec![],
        None,
        None,
        next.clone(),
        None,
    ))
    .unwrap();
    assert_eq!(*result.downcast::<i32>().unwrap(), 7);
    drop(InterceptorsConsumer::transformDeferred(next));
}

#[test]
fn cold_continuation_subscribes_independently_after_each_poll() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let calls = Arc::new(AtomicUsize::new(0));
    let next: CallHandler = Arc::new({
        let calls = calls.clone();
        move || {
            let call = calls.fetch_add(1, Ordering::Relaxed) + 1;
            Box::pin(async move { Ok(Arc::new(call) as Instance) })
        }
    });
    let outer: NestInterceptor = Arc::new(|_, next| {
        Box::pin(async move { Ok(Arc::new(NativeResultStream::defer(next)) as Instance) })
    });
    let result =
        block_on(InterceptorsConsumer.intercept(vec![outer], vec![], None, None, next, None))
            .unwrap();
    let result = result.downcast_ref::<NativeResultStream>().unwrap();
    drop(result.takeStream().unwrap());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    for expected in [1usize, 2] {
        let value = block_on(result.lastValue()).unwrap();
        assert_eq!(*value.downcast::<usize>().unwrap(), expected);
    }
}

#[test]
fn destroying_an_unsent_cold_stream_leaves_the_producer_unstarted() {
    let value = Arc::new(NativeResultStream::from_factory(
        || -> futures_util::stream::Empty<Result<Instance, String>> {
            panic!("the unsent stream must not start")
        },
    )) as Instance;
    block_on(crate::helpers::destroy_unsent_body::destroyUnsentBody(
        &value,
    ));
    let stream = value.downcast_ref::<NativeResultStream>().unwrap();
    assert!(stream.takeStream().is_err());
}

#[test]
fn cancelling_a_cold_subscription_drops_only_its_producer() {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Poll, Waker},
    };

    struct DropProbe(Arc<AtomicUsize>);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let dropped = Arc::new(AtomicUsize::new(0));
    let stream = NativeResultStream::defer(Arc::new({
        let dropped = dropped.clone();
        move || {
            let probe = DropProbe(dropped.clone());
            Box::pin(async move {
                let producer = futures_util::stream::poll_fn(move |_| {
                    let _ = &probe;
                    Poll::Pending
                });
                Ok(Arc::new(NativeResultStream::new(producer)) as Instance)
            })
        }
    }));
    let mut first = stream.takeStream().unwrap();
    let mut second = stream.takeStream().unwrap();
    let mut cx = Context::from_waker(Waker::noop());

    assert!(first.as_mut().poll_next(&mut cx).is_pending());
    assert!(second.as_mut().poll_next(&mut cx).is_pending());
    drop(first);
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
    assert!(second.as_mut().poll_next(&mut cx).is_pending());
    drop(second);
    assert_eq!(dropped.load(Ordering::Relaxed), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuation_restores_scope_at_handle_time_across_tasks() {
    let interceptor: NestInterceptor = Arc::new(|_, next| {
        Box::pin(async move {
            let pending = withAsyncScope(Arc::new(17usize), async move { next() }).await;
            assert_eq!(*currentAsyncScope::<usize>().unwrap(), 3);
            let result = tokio::spawn(withAsyncScope(Arc::new(29usize), pending))
                .await
                .unwrap();
            assert_eq!(*currentAsyncScope::<usize>().unwrap(), 3);
            result
        })
    });
    let next: CallHandler = Arc::new(|| {
        let before = currentAsyncScope::<usize>().unwrap();
        Box::pin(async move {
            tokio::task::yield_now().await;
            assert!(Arc::ptr_eq(&before, &currentAsyncScope::<usize>().unwrap()));
            Ok(before as Instance)
        })
    });
    let value = withAsyncScope(
        Arc::new(3usize),
        InterceptorsConsumer.intercept(vec![interceptor], vec![], None, None, next, None),
    )
    .await
    .unwrap();
    assert_eq!(*value.downcast::<usize>().unwrap(), 17);
    assert!(currentAsyncScope::<usize>().is_none());
}
