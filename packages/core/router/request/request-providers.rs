use crate::injector::{
    instance_wrapper::{InjectionToken, Provider, Scope},
    module::ProviderRegistration,
};
use crate::interfaces::module_definition_interface::NativeProvider;
pub fn requestProvider() -> NativeProvider {
    let mut registration = ProviderRegistration::custom(
        InjectionToken::named(super::request_constants::REQUEST),
        "REQUEST",
        Provider::Factory { inject: Vec::new() },
    );
    registration.scope = Scope::REQUEST;
    NativeProvider::new(registration)
}

/// No payload is JS undefined, not a successfully resolved Rust instance.
pub(crate) fn noop() -> Option<crate::injector::instance_wrapper::Instance> {
    None
}
