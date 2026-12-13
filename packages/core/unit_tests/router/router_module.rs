use crate::{
    injector::instance_wrapper::{InjectionToken, Provider},
    interfaces::module_definition_interface::ModuleDefinition,
    router::{
        interfaces::routes_interface::RouteTreeEntry,
        router_module::{ROUTES, RouterModule},
    },
};
struct Parent;
struct Child;
fn entry<T: 'static>(path: &str, children: Vec<RouteTreeEntry>) -> RouteTreeEntry {
    RouteTreeEntry {
        path: path.into(),
        module: Some(InjectionToken::of::<T>()),
        children,
    }
}
#[test]
fn register_returns_dynamic_module_with_original_routes_value() {
    let mut routes = vec![entry::<Parent>(
        "admin",
        vec![entry::<Child>("users", vec![])],
    )];
    let ModuleDefinition::Dynamic(metadata) = RouterModule::register(&routes).unwrap() else {
        panic!("expected dynamic module")
    };
    routes[0].children[0].path = "changed".into();
    let provider = &metadata.providers[0].registration;
    assert_eq!(provider.token, ROUTES());
    let Provider::Value(value) = &provider.provider else {
        panic!("expected value provider")
    };
    let original = value.downcast_ref::<Vec<RouteTreeEntry>>().unwrap();
    let mounts = RouterModule::new(original).unwrap();
    assert_eq!(
        mounts.getModulePath(&InjectionToken::of::<Parent>()),
        Some("/admin")
    );
    assert_eq!(
        mounts.getModulePath(&InjectionToken::of::<Child>()),
        Some("/admin/users")
    );
}
#[test]
fn explicit_reject_policy_rejects_conflicting_mount_paths_for_same_module() {
    assert!(
        RouterModule::register_with_policy(&vec![
            entry::<Parent>("a", vec![]),
            entry::<Parent>("b", vec![])
        ], crate::router::router_module::MountConflictPolicy::Reject)
        .is_err()
    );
}
