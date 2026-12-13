use crate::{
    Controller, Injectable, Module,
    injector::instance_wrapper::InjectionToken,
    interfaces::module_definition_interface::{NativeModule, NativeProvider},
    repl::{ReplOptions, ReplServer, repl},
    unit_tests::support::executor::block_on,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
#[derive(Default)]
pub struct Service;
#[Injectable]
impl Service {
    pub fn findAll(&self) -> &str {
        "items"
    }
    pub fn findOne(&self) -> &str {
        self.private()
    }
    fn private(&self) -> &str {
        "item"
    }
    pub fn staticMethod() -> &'static str {
        "static"
    }
}
#[derive(Default)]
pub struct Scoped;
#[Injectable(scope=REQUEST)]
impl Scoped {
    pub fn inspect(&self) -> usize {
        42
    }
}
#[derive(Default)]
struct DemoController;
#[Controller("demo")]
impl DemoController {
    #[Get]
    pub fn read(&self) -> String {
        "ok".into()
    }
}
fn service_key() -> NativeProvider {
    NativeProvider::value(InjectionToken::named("KEY"), "key", Arc::new(String::from("Service")))
}
fn one() -> NativeProvider {
    NativeProvider::value(InjectionToken::named("SHARED"), "one", Arc::new(1i64))
}
struct AbstractService;
fn named_service() -> NativeProvider {
    NativeProvider::value(
        InjectionToken::named("NAMED_SERVICE"),
        "named-service",
        Arc::new(Service),
    )
}
fn substituted_service() -> NativeProvider {
    NativeProvider::value(
        InjectionToken::of::<AbstractService>(),
        "AbstractService",
        Arc::new(Service),
    )
}
fn two() -> NativeProvider {
    NativeProvider::value(InjectionToken::named("SHARED"), "two", Arc::new(2i64))
}
#[derive(Default)]
#[Module(providers=[Service,Scoped],custom_providers=[one(),service_key(),named_service(),substituted_service()],controllers=[DemoController],exports=[Service,Scoped])]
struct ModuleA;
#[derive(Default)]
#[Module(custom_providers=[two()])]
struct ModuleB;
#[derive(Default)]
#[Module(imports=[ModuleA,ModuleB])]
struct Root;
pub fn server() -> ReplServer {
    block_on(repl(&Root::definition(), ReplOptions::default())).unwrap()
}
pub fn text(value: crate::repl::repl_interfaces::ReplValue) -> String {
    match value {
        crate::repl::repl_interfaces::ReplValue::Text(t) => t,
        _ => panic!("expected REPL text"),
    }
}
pub fn instance(
    value: crate::repl::repl_interfaces::ReplValue,
) -> crate::injector::instance_wrapper::Instance {
    match value {
        crate::repl::repl_interfaces::ReplValue::Instance(i) => i.one().unwrap(),
        _ => panic!("expected REPL instance"),
    }
}
// Shared fixture for integration-level shutdown and repeated close tests.
pub struct HookService(pub Arc<AtomicUsize>);
#[Injectable]
impl HookService {
    #[Inject]
    fn new(#[Inject("close-count")] c: Arc<AtomicUsize>) -> Self {
        Self(c)
    }
    #[OnModuleDestroy]
    fn destroyed(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
pub fn hook_server(counter: Arc<AtomicUsize>) -> ReplServer {
    use crate::interfaces::module_definition_interface::{
        ModuleDefinition, ModuleMetadata, NativeInjectable,
    };
    #[derive(Default)]
    struct HookRoot;
    let mut m = ModuleMetadata::new::<HookRoot>("HookRoot");
    m.providers.push(HookService::provider());
    m.providers.push(NativeProvider::value(
        InjectionToken::named("close-count"),
        "counter",
        counter,
    ));
    block_on(repl(
        &ModuleDefinition::static_module(m),
        ReplOptions::default(),
    ))
    .unwrap()
}
