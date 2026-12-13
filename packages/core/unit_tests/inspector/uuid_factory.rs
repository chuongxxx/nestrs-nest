use crate::inspector::uuid_factory::UuidFactory;
use std::{collections::HashSet, sync::Mutex, thread};
#[test]
fn random_native_identifiers_unique_concurrently() {
    let ids = Mutex::new(HashSet::new());
    thread::scope(|s| {
        for _ in 0..8 {
            let ids = &ids;
            s.spawn(move || {
                for _ in 0..200 {
                    assert!(ids.lock().unwrap().insert(UuidFactory::random_id()));
                }
            });
        }
    });
    assert_eq!(ids.into_inner().unwrap().len(), 1600);
}

#[test]
fn preview_allowlist_uses_type_identity_and_is_idempotent() {
    use crate::inspector::InitializeOnPreviewAllowlist as List;
    use std::any::TypeId;
    struct First;
    struct Second;
    let a = TypeId::of::<First>();
    let b = TypeId::of::<Second>();
    assert!(!List::has(a));
    List::add(a);
    List::add(a);
    assert!(List::has(a));
    assert!(!List::has(b));
}

#[test]
fn deterministic_mode_and_module_identifiers_are_isolated_from_parallel_tests() {
    use crate::injector::module::Module;
    use crate::inspector::{
        deterministic_uuid_registry::DeterministicUuidRegistry as Registry,
        uuid_factory::UuidFactoryMode,
    };
    const CHILD: &str = "NESTRS_UUID_PROBE";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("deterministic_mode_and_module_identifiers_are_isolated_from_parallel_tests")
            .arg("--nocapture")
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }
    UuidFactory::set_mode(UuidFactoryMode::Deterministic);
    Registry::clear();
    let expected = Registry::get("M__Pages", 0);
    Registry::clear();
    let first = Module::new::<()>("Pages");
    let second = Module::new::<()>("Pages");
    assert_eq!(first.id(), expected);
    assert_ne!(first.id(), second.id());
    Registry::clear();
    assert_eq!(UuidFactory::get("M__Pages"), expected);
    UuidFactory::set_mode(UuidFactoryMode::Random);
    assert_eq!(UuidFactory::get("M__Pages").len(), 21);
}
