use crate::{
    adapters::HttpValue,
    exceptions::{
        base_exception_filter::HttpError, external_exceptions_handler::ExternalFilterMetadata,
    },
    helpers::{external_context_creator::*, interfaces::ParamMetadata},
    injector::{container::NestContainer, instance_wrapper::Instance},
    pipes::{
        params_token_factory::RouteParamtypes,
        pipes_consumer::{PipeFuture, PipeTransform},
    },
    unit_tests::support::executor::block_on,
};
use std::{
    any::TypeId,
    sync::{Arc, Mutex},
};
struct Host;
struct Extract;
impl ParamsFactory for Extract {
    fn exchangeKeyForValue(
        &self,
        _: RouteParamtypes,
        data: Option<String>,
        args: Vec<Instance>,
    ) -> PipeFuture {
        Box::pin(async move {
            let i = data.unwrap().parse::<usize>().unwrap();
            Ok(args[i].clone())
        })
    }
}
fn definition(context: &str) -> ExternalContextDefinition {
    ExternalContextDefinition {
        controller: TypeId::of::<Host>(),
        methodName: "handler".into(),
        contextType: context.into(),
        metadataKey: "args".into(),
        parameters: Default::default(),
        paramsFactory: Some(Arc::new(Extract)),
        enhancers: Default::default(),
        options: Default::default(),
    }
}
fn callback() -> CallHandlerWithArgs {
    Arc::new(|args| Box::pin(async move { Ok(args[0].clone()) }))
}
#[test]
fn external_pipeline_applies_guards_pipes_interceptors_and_filter_in_rpc_context() {
    let container = Arc::new(NestContainer::default());
    let creator = ExternalContextCreator::fromContainer(&container);
    let mut d = definition("rpc");
    let log = Arc::new(Mutex::new(Vec::new()));
    let log_guard = log.clone();
    d.enhancers.guards.push(Arc::new(move |ctx| {
        let log = log_guard.clone();
        Box::pin(async move {
            assert_eq!(ctx.getType(), "rpc");
            assert_eq!(ctx.getHandler(), Some("handler"));
            log.lock().unwrap().push("guard");
            Ok(ctx
                .switchToRpc()
                .getData()
                .unwrap()
                .downcast_ref::<String>()
                .unwrap()
                != "blocked")
        })
    }));
    let log_pipe = log.clone();
    let pipe: PipeTransform = Arc::new(move |value, _| {
        let log = log_pipe.clone();
        Box::pin(async move {
            log.lock().unwrap().push("pipe");
            Ok(Arc::new(format!("{}!", value.downcast_ref::<String>().unwrap())) as Instance)
        })
    });
    d.parameters.insert(
        0,
        ParamMetadata {
            index: 0,
            kind: RouteParamtypes::Body,
            data: Some("0".into()),
            metatype: Some(TypeId::of::<String>()),
            pipes: vec![pipe],
            schema: None,
            factory: None,
        },
    );
    let log_interceptor = log.clone();
    d.enhancers.interceptors.push(Arc::new(move |_, next| {
        let log = log_interceptor.clone();
        Box::pin(async move {
            log.lock().unwrap().push("before");
            let r = next().await?;
            log.lock().unwrap().push("after");
            Ok(r)
        })
    }));
    d.enhancers.filters.push(ExternalFilterMetadata {
        statuses: vec![403],
        func: Arc::new(|err, ctx| {
            Box::pin(async move {
                assert_eq!(err.status(), 403);
                assert_eq!(ctx.getType(), "rpc");
                Ok(Some(Arc::new("filtered".to_owned()) as Instance))
            })
        }),
    });
    let call = creator.create(d, callback()).unwrap();
    let result = block_on(call(vec![Arc::new("hello".to_owned())])).unwrap();
    assert_eq!(*result.downcast::<String>().unwrap(), "hello!");
    assert_eq!(
        *log.lock().unwrap(),
        vec!["guard", "before", "pipe", "after"]
    );
    let result = block_on(call(vec![Arc::new("blocked".to_owned())])).unwrap();
    assert_eq!(*result.downcast::<String>().unwrap(), "filtered");
}
#[test]
fn external_metadata_cache_separates_context_and_metadata_keys_and_honors_options() {
    let container = Arc::new(NestContainer::default());
    let creator = ExternalContextCreator::new(&container);
    let rpc = definition("rpc");
    let mut ws = definition("ws");
    ws.parameters.insert(
        2,
        ParamMetadata {
            index: 2,
            kind: RouteParamtypes::Custom,
            data: None,
            metatype: None,
            pipes: vec![],
            schema: None,
            factory: Some(Arc::new(|_, _| {
                Box::pin(async { Ok(Arc::new(HttpValue::Null) as Instance) })
            })),
        },
    );
    assert_eq!(creator.getMetadata(&rpc).unwrap().argsLength, 0);
    assert_eq!(creator.getMetadata(&ws).unwrap().argsLength, 3);
    let mut other = rpc.clone();
    other.metadataKey = "other".into();
    other
        .enhancers
        .guards
        .push(Arc::new(|_| Box::pin(async { Ok(false) })));
    other.options.guards = false;
    let call = creator.create(other, callback()).unwrap();
    assert_eq!(
        *block_on(call(vec![Arc::new(7usize)]))
            .unwrap()
            .downcast::<usize>()
            .unwrap(),
        7
    );
    let mut nofilter = definition("http");
    nofilter.options.filters = false;
    nofilter
        .enhancers
        .guards
        .push(Arc::new(|_| Box::pin(async { Ok(false) })));
    let call = creator.create(nofilter, callback()).unwrap();
    let denied = block_on(call(vec![Arc::new(7usize)])).unwrap_err();
    assert!(denied.typedCause::<nest_common::ForbiddenException>().is_some());
    assert!(matches!(denied.responseError(), HttpError::Exception { status: 403, .. }));
}

#[test]
fn same_handler_reconfiguration_uses_its_own_parameter_snapshot() {
    let container = Arc::new(NestContainer::default());
    let creator = ExternalContextCreator::new(&container);
    let mut d = definition("rpc");
    let mut param = ParamMetadata {
        index: 0,
        kind: RouteParamtypes::Body,
        data: Some("0".into()),
        metatype: None,
        pipes: vec![],
        schema: None,
        factory: None,
    };
    d.parameters.insert(0, param.clone());
    let original = creator.create(d.clone(), callback()).unwrap();
    param.data = Some("1".into());
    d.parameters.insert(0, param.clone());
    let changed = creator.create(d.clone(), callback()).unwrap();
    let args: Vec<Instance> = vec![Arc::new(1usize), Arc::new(2usize)];
    assert_eq!(
        *block_on(original(args.clone()))
            .unwrap()
            .downcast::<usize>()
            .unwrap(),
        1
    );
    assert_eq!(
        *block_on(changed(args))
            .unwrap()
            .downcast::<usize>()
            .unwrap(),
        2
    );
    param.index = 1024;
    d.parameters.insert(0, param);
    assert!(creator.create(d, callback()).is_err());
}
#[test]
fn external_pipe_parameters_progress_independently_and_keep_indices() {
    use std::{
        future::poll_fn,
        sync::atomic::{AtomicUsize, Ordering},
        task::Poll,
    };
    let container = Arc::new(NestContainer::default());
    let creator = ExternalContextCreator::new(&container);
    let mut d = definition("rpc");
    let count = Arc::new(AtomicUsize::new(0));
    for index in 0..2 {
        let count = count.clone();
        let pipe: PipeTransform = Arc::new(move |value, _| {
            let count = count.clone();
            Box::pin(async move {
                count.fetch_add(1, Ordering::SeqCst);
                poll_fn(|cx| {
                    if count.load(Ordering::SeqCst) == 2 {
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
        d.parameters.insert(
            index,
            ParamMetadata {
                index,
                kind: RouteParamtypes::Body,
                data: Some((1 - index).to_string()),
                metatype: None,
                pipes: vec![pipe],
                schema: None,
                factory: None,
            },
        );
    }
    let callback: CallHandlerWithArgs = Arc::new(|args| {
        Box::pin(async move {
            assert_eq!(*args[0].downcast_ref::<usize>().unwrap(), 2);
            assert_eq!(*args[1].downcast_ref::<usize>().unwrap(), 1);
            Ok(args[0].clone())
        })
    });
    let call = creator.create(d, callback).unwrap();
    block_on(call(vec![Arc::new(1usize), Arc::new(2usize)])).unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn external_pipe_failure_preserves_sibling_work_without_invoking_handler() {
    let container = Arc::new(NestContainer::default());
    let creator = ExternalContextCreator::new(&container);
    let mut d = definition("rpc");
    let finished = Arc::new(tokio::sync::Notify::new());
    for index in 0..2 {
        let finished = finished.clone();
        let pipe: PipeTransform = Arc::new(move |value, _| {
            let finished = finished.clone();
            Box::pin(async move {
                if index == 0 { return Err("rejected".into()); }
                tokio::task::yield_now().await;
                finished.notify_one();
                Ok(value)
            })
        });
        d.parameters.insert(index, ParamMetadata {
            index, kind: RouteParamtypes::Body, data: Some(index.to_string()),
            metatype: None, pipes: vec![pipe], schema: None, factory: None,
        });
    }
    let call = creator.create(d, Arc::new(|_| panic!("handler must not run"))).unwrap();
    assert!(call(vec![Arc::new(1usize), Arc::new(2usize)]).await.is_err());
    tokio::time::timeout(std::time::Duration::from_secs(2), finished.notified()).await.unwrap();
}
