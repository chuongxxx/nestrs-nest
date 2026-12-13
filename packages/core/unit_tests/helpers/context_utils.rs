use crate::{
    adapters::HttpValue,
    helpers::{context_utils::ContextUtils, execution_context_host::ContextArgument},
    injector::instance_wrapper::Instance,
    pipes::params_token_factory::RouteParamtypes,
    router::router_execution_context::{HandlerMetadata, ParamProperties, RouterExecutionContext},
    unit_tests::support::executor::block_on,
};
use std::{any::TypeId, sync::Arc};
fn param(index: usize, kind: RouteParamtypes) -> ParamProperties {
    ParamProperties {
        index,
        kind,
        data: None,
        metatype: None,
        schema: None,
        pipes: vec![],
    }
}
fn handler() -> HandlerMetadata {
    HandlerMetadata::new(
        "callback",
        Arc::new(|_, _, _, _| Box::pin(async { Ok(Arc::new(HttpValue::Null) as Instance) })),
    )
}
#[test]
fn get_arguments_length_uses_max_index_and_rejects_duplicate() {
    let params = vec![
        param(0, RouteParamtypes::Request),
        param(4, RouteParamtypes::Body),
    ];
    assert_eq!(ContextUtils::getArgumentsLength(&params).unwrap(), 5);
    assert_eq!(ContextUtils::getArgumentsLength(&[]).unwrap(), 0);
    assert!(ContextUtils::getArgumentsLength(&[params[0].clone(), params[0].clone()]).is_err());
    assert!(ContextUtils::getArgumentsLength(&[param(1024, RouteParamtypes::Body)]).is_err());
}
#[test]
fn create_null_array_and_merge_metatypes() {
    let utils = ContextUtils;
    let values = ContextUtils::createNullArray(3);
    assert!(
        values
            .iter()
            .all(|v| matches!(v.downcast_ref::<HttpValue>(), Some(HttpValue::Null)))
    );
    let params = vec![
        param(0, RouteParamtypes::Request),
        param(2, RouteParamtypes::Body),
    ];
    let types = vec![
        Some(TypeId::of::<String>()),
        None,
        Some(TypeId::of::<u32>()),
    ];
    let merged = utils.mergeParamsMetatypes(&params, Some(&types));
    assert_eq!(merged[1].metatype, types[2]);
    assert_eq!(utils.mergeParamsMetatypes(&params, None)[0].metatype, None);
    let mut metadata = handler();
    metadata.params = merged;
    assert_eq!(utils.reflectCallbackParamtypes(&metadata).unwrap(), types);
    assert_eq!(utils.mapParamType("3:1"), "3");
}
#[test]
fn custom_factory_and_context_factory_preserve_data_and_callback_identity() {
    let utils = ContextUtils;
    let context =
        utils.getContextFactory("rpc", Some(TypeId::of::<u32>()), Some("callback".into()));
    let extractor = utils.getCustomFactory(
        Arc::new(|data, ctx| {
            Box::pin(async move {
                assert_eq!(data.as_deref(), Some("key"));
                assert_eq!(ctx.getType(), "rpc");
                assert_eq!(ctx.getClass(), Some(TypeId::of::<u32>()));
                assert_eq!(ctx.getHandler(), Some("callback"));
                Ok(ctx.getArgByIndex(0).unwrap().clone())
            })
        }),
        Some("key".into()),
        context,
    );
    let value: ContextArgument = Arc::new(77u32);
    assert_eq!(
        *block_on(extractor(vec![value]))
            .unwrap()
            .downcast::<u32>()
            .unwrap(),
        77
    );
}
#[test]
fn validates_custom_factory_and_passthrough_metadata() {
    let utils = ContextUtils;
    let mut metadata = handler();
    metadata.params = vec![
        param(0, RouteParamtypes::Response),
        param(1, RouteParamtypes::Custom),
    ];
    assert!(utils.reflectPassthrough(&metadata));
    metadata.responseHandled = true;
    assert!(!utils.reflectPassthrough(&metadata));
    assert!(RouterExecutionContext::validateMetadata(&metadata).is_err());
    metadata.customParams.insert(
        1,
        Arc::new(|_, _| Box::pin(async { Ok(Arc::new(HttpValue::Null) as Instance) })),
    );
    assert!(RouterExecutionContext::validateMetadata(&metadata).is_ok());
}

#[test]
fn typed_context_hooks_preserve_order_and_prefer_bound_instance() {
    use crate::helpers::context_creator::ContextCreator;
    struct Creator;
    impl ContextCreator<u8> for Creator {
        fn reflectMethodMetadata<'a>(&self, method: &'a [u8]) -> &'a [u8] {
            &method[1..]
        }
    }
    assert_eq!(Creator.createContext(&[1], &[2], &[3, 4]), [1, 2, 4]);
    assert_eq!(Creator.pickEnhancer(Some(1), Some(2)), Some(1));
    assert_eq!(Creator.pickEnhancer(None, Some(2)), Some(2));
    assert_eq!(Creator.pickEnhancer(None, None), None);
}

#[test]
fn callback_metadata_and_interceptor_context_follow_the_method() {
    use crate::services::Reflector;
    use nest_common::contracts::metadata::{MetadataTarget, MetadataValue};
    struct Endpoint;
    let instance: Instance = Arc::new(Endpoint);
    let class = TypeId::of::<Endpoint>();
    let reflector = Reflector::new();
    let mut target = MetadataTarget::class::<Endpoint>();
    target.method = Some("create".into());
    reflector.set("role", target, MetadataValue::Bool(false));
    assert_eq!(
        ContextUtils.reflectCallbackMetadata(&reflector, &instance, "create", "role"),
        Some(MetadataValue::Bool(false))
    );
    assert_eq!(
        ContextUtils.reflectCallbackMetadata(&reflector, &instance, "read", "role"),
        None
    );
    let context = crate::interceptors::InterceptorsConsumer.createContext(
        vec![Arc::new(42u32)],
        Some(class),
        Some("create".into()),
    );
    assert_eq!(context.getClass(), Some(class));
    assert_eq!(context.getHandler(), Some("create"));
    assert_eq!(context.getTypedArg::<u32>(0).as_deref(), Some(&42));
}

#[test]
fn class_scope_distinguishes_absence_and_explicit_false() {
    use crate::helpers::{
        get_class_scope::{ScopeOptions, getClassScope},
        is_durable::isDurable,
    };
    use nest_common::Scope;
    assert_eq!(getClassScope(None), None);
    assert_eq!(isDurable(None), None);
    for durable in [None, Some(false), Some(true)] {
        let opts = ScopeOptions {
            scope: Some(Scope::REQUEST),
            durable,
        };
        assert_eq!(getClassScope(Some(&opts)), Some(Scope::REQUEST));
        assert_eq!(isDurable(Some(&opts)), durable);
    }
}

#[test]
fn external_filter_priority_replacement_and_unhandled_logging() {
    use crate::exceptions::{
        HttpError, external_exception_filter::ExternalExceptionFilter,
        external_exception_filter_context::ExternalExceptionFilterContext,
        external_exceptions_handler::ExternalFilterMetadata,
    };
    use nest_common::ExecutionContextHost;
    let f = |code: u32| ExternalFilterMetadata {
        statuses: vec![409],
        func: Arc::new(move |_, _| Box::pin(async move { Ok(Some(Arc::new(code) as Instance)) })),
    };
    let mut handler = ExternalExceptionFilterContext.create(&[f(1)], &[f(2)], &[f(3)]);
    let host = || ExecutionContextHost::new(vec![], None, None);
    let conflict = || HttpError::new(409, "conflict");
    assert_eq!(
        *block_on(handler.next(conflict(), host()))
            .unwrap()
            .downcast::<u32>()
            .unwrap(),
        3
    );
    handler.setCustomFilters(vec![f(4)]);
    assert_eq!(
        *block_on(handler.next(conflict(), host()))
            .unwrap()
            .downcast::<u32>()
            .unwrap(),
        4
    );
    handler.setCustomFilters(vec![]);
    assert!(
        block_on(handler.invokeCustomFilters(conflict(), host()))
            .unwrap()
            .is_none()
    );
    let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let copy = counter.clone();
    let sink: nest_common::contracts::http_error::LogSink = Arc::new(move |text| {
        if text.contains("external failure") {
            copy.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    });
    let error = HttpError::Unknown("external failure".into());
    assert_eq!(
        ExternalExceptionFilter
            .catchWithLogger(error.clone(), Some(&sink))
            .err(),
        Some(error)
    );
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 1);
}
