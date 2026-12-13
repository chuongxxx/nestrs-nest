use crate::helpers::router_method_factory::{REQUEST_METHOD_MAP, RouterMethodFactory};
#[test]
fn all_upstream_methods_and_adapter_fallback() {
    let factory = RouterMethodFactory;
    for (i, name) in REQUEST_METHOD_MAP.iter().enumerate() {
        assert_eq!(factory.get(|s| Some(s.to_owned()), i).unwrap(), *name);
    }
    assert_eq!(
        factory.get(|s| (s == "use").then_some("fallback"), 16),
        Some("fallback")
    );
    assert_eq!(
        factory.get(|s| (s == "use").then_some("fallback"), usize::MAX),
        Some("fallback")
    );
    assert_eq!(factory.get::<()>(|_| None, 0), None);
}

#[test]
fn route_messages_accept_the_request_method_enum() {
    use crate::helpers::messages::{ROUTE_MAPPED_MESSAGE, VERSIONED_ROUTE_MAPPED_MESSAGE};
    use nest_common::enums::RequestMethod;
    assert_eq!(ROUTE_MAPPED_MESSAGE("/a", RequestMethod::GET), "Mapped {/a, GET} route");
    assert_eq!(VERSIONED_ROUTE_MAPPED_MESSAGE("/a", RequestMethod::QUERY, &[None,Some("2".into())]),
        "Mapped {/a, QUERY} (version: Neutral,2) route");
}

#[test]
fn initialization_controller_and_context_diagnostics() {
    use crate::helpers::messages::*;
    assert_eq!(
        MODULE_INIT_MESSAGE("Orders"),
        "Orders dependencies initialized"
    );
    assert_eq!(
        CONTROLLER_MAPPING_MESSAGE("Orders", "/orders"),
        "Orders {/orders}:"
    );
    assert_eq!(
        VERSIONED_CONTROLLER_MAPPING_MESSAGE("Orders", "/orders", &[Some("1".into()), None]),
        "Orders {/orders} (version: 1,Neutral):"
    );
    assert_eq!(
        INVALID_EXECUTION_CONTEXT("send", "rpc"),
        "Calling send is not allowed in this context. Your current execution context is \"rpc\"."
    );
}
