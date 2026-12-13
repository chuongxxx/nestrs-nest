use crate::{
    guards::guards_consumer::Guard, helpers::assert_enhancer::*,
    injector::instance_wrapper::Instance,
};
use std::sync::Arc;
#[test]
fn valid_native_guard_passes_and_invalid_guard_fails_closed() {
    let g: Guard = Arc::new(|_| Box::pin(async { Ok(true) }));
    let good: Instance = Arc::new(g);
    assert!(assertEnhancer(&good, EnhancerKind::Guard, None).is_ok());
    let bad: Instance = Arc::new("broken".to_string());
    assert_eq!(describeEnhancer(&bad), "broken");
    assert!(
        assertEnhancer(&bad, EnhancerKind::Guard, Some("BadGuard"))
            .unwrap_err()
            .to_string()
            .contains("canActivate")
    );
}
#[test]
fn invalid_filter_warns_and_is_not_treated_as_guard() {
    let bad: Instance = Arc::new(5i64);
    let mut warning = String::new();
    assert!(!warnOnInvalidFilter(&bad, Some("BadFilter"), |msg| {
        warning = msg.to_owned()
    }));
    assert!(warning.contains("BadFilter"));
    assert!(warning.contains("catch"));
}

#[test]
fn enhancer_diagnostics_preserve_class_scalar_and_json_shape() {
    for (value, expected) in [
        (Arc::new(45usize) as Instance, "45"),
        (Arc::new(serde_json::json!([])), "an array"),
        (Arc::new(serde_json::json!({})), "an object"),
        (Arc::new(crate::injector::instance_wrapper::InjectionToken::of::<EnhancerKind>()), "class EnhancerKind"),
    ] {
        assert_eq!(describeEnhancer(&value), expected);
    }
}
