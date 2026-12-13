#![allow(non_snake_case)]
use nest_core::{
    ContextOptions, ForwardRef, Injectable, Module, NativeMicroservicesModule,
    NativeWebSocketAdapter, NestApplicationContext, NestFactory, NestFactoryOptions,
    adapters::{AbstractHttpAdapter, MemoryHttpAdapter, StreamFuture},
    application_config::ApplicationConfig,
    injector::instance_wrapper::InjectionToken,
    interfaces::{NativeModule, NativeProvider},
};
use std::sync::{Arc, Mutex, OnceLock, Weak};

trait Port: Send + Sync {
    fn read(&self) -> u32;
}
struct Source;
impl Port for Source {
    fn read(&self) -> u32 {
        41
    }
}
struct Proxy(Arc<dyn Port>);
impl Port for Proxy {
    fn read(&self) -> u32 {
        self.0.read() + 1
    }
}
fn port() -> NativeProvider {
    NativeProvider::contract::<dyn Port>(Arc::new(Source))
}
struct Consumer {
    port: Arc<dyn Port>,
    optional: Option<Arc<dyn Port>>,
}
#[Injectable]
impl Consumer {
    fn new(port: Arc<dyn Port>, optional: Option<Arc<dyn Port>>) -> Self {
        Self { port, optional }
    }
}
#[Module(providers = [Consumer, port()])]
#[derive(Default)]
struct Contracts;

#[tokio::test]
async fn constructor_inference_and_contract_substitution() {
    let context = ContextOptions::default()
        .withContractDecorator::<dyn Port>(|inner| Ok(Arc::new(Proxy(inner))));
    let app = NestFactory::createApplicationContext(
        &Contracts::definition(),
        NestFactoryOptions {
            context,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let consumer = app
        .get(&InjectionToken::of::<Consumer>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Consumer>()
        .unwrap();
    assert_eq!(consumer.port.read(), 42);
    assert!(Arc::ptr_eq(
        &consumer.port,
        consumer.optional.as_ref().unwrap()
    ));
    struct Unregistered;
    assert_eq!(
        InjectionToken::of::<Unregistered>().reflectedName(),
        Some(std::any::type_name::<Unregistered>())
    );
}

struct Parent(Arc<Child>);
struct Child(ForwardRef<Parent>);
#[Injectable]
impl Parent {
    fn new(child: Arc<Child>) -> Self {
        Self(child)
    }
}
#[Injectable(scope = TRANSIENT)]
impl Child {
    fn new(#[Inject("INQUIRER")] parent: ForwardRef<Parent>) -> Self {
        assert!(parent.get().is_err());
        Self(parent)
    }
}
#[Module(providers = [Parent, Child])]
#[derive(Default)]
struct Family;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_parent_is_bound_without_manual_shell() {
    for workers in [1, 4] {
        let app = NestFactory::createApplicationContext(
            &Family::definition(),
            NestFactoryOptions {
                workers,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let parent = app
            .get(&InjectionToken::of::<Parent>(), None)
            .unwrap()
            .one()
            .unwrap()
            .downcast::<Parent>()
            .unwrap();
        assert!(Arc::ptr_eq(&parent, &parent.0.0.get().unwrap()));
    }
}

#[derive(Default)]
struct Owner(OnceLock<Arc<Observer>>);
struct Observer(Weak<Owner>);
#[Injectable]
impl Owner {
    fn new(child: Arc<Observer>) -> Self {
        Self(OnceLock::from(child))
    }
}
#[Injectable(scope = TRANSIENT)]
impl Observer {
    fn new(#[Inject("INQUIRER")] parent: Arc<Owner>) -> Self {
        assert!(parent.0.get().is_none());
        Self(Arc::downgrade(&parent))
    }
}
#[Module(providers = [Owner, Observer])]
#[derive(Default)]
struct Shells;
#[tokio::test]
async fn eager_parent_keeps_allocation() {
    let context =
        ContextOptions::default().withPrototype::<Owner>(Owner::default, |shell, value| {
            shell
                .0
                .set(value.0.get().unwrap().clone())
                .map_err(|_| "duplicate".into())
        });
    let app = NestFactory::createApplicationContext(
        &Shells::definition(),
        NestFactoryOptions {
            context,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let owner = app
        .get(&InjectionToken::of::<Owner>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Owner>()
        .unwrap();
    assert!(Arc::ptr_eq(
        &owner,
        &owner.0.get().unwrap().0.upgrade().unwrap()
    ));
}

#[Injectable]
struct AutoOwner {
    #[Inject]
    observer: OnceLock<Arc<AutoObserver>>,
}
struct AutoObserver(Weak<AutoOwner>);
#[Injectable(scope = TRANSIENT)]
impl AutoObserver {
    fn new(#[Inject("INQUIRER")] parent: Arc<AutoOwner>) -> Self {
        assert!(parent.observer.get().is_none());
        Self(Arc::downgrade(&parent))
    }
}
#[Module(providers = [AutoOwner, AutoObserver])]
#[derive(Default)]
struct Automatic;

#[tokio::test]
async fn preview_exposes_only_the_safe_unpopulated_shell() {
    let mut options = NestFactoryOptions::default();
    options.context.preview = true;
    let app = NestFactory::createApplicationContext(&Automatic::definition(), options)
        .await
        .unwrap();
    let token = InjectionToken::of::<AutoOwner>();
    let a = app
        .get(&token, None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<AutoOwner>()
        .unwrap();
    let b = app
        .resolve(&token, None, None)
        .await
        .unwrap()
        .one()
        .unwrap()
        .downcast::<AutoOwner>()
        .unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    assert!(a.observer.get().is_none());
}

#[tokio::test]
async fn failed_load_retries_and_disposes_partial_modules() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let mut opts = NestFactoryOptions::default();
    let driver = Arc::new(Driver::default());
    let ms = driver.clone();
    opts.moduleLoaders.microservices = Some(Arc::new(move || {
        let module: Arc<dyn NativeMicroservicesModule> = ms.clone();
        Box::pin(async move { Ok(Some(module)) })
    }));
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    opts.moduleLoaders.socket = Some(Arc::new(move || {
        let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
        Box::pin(async move {
            if first {
                Err("temporary failure".into())
            } else {
                Ok(None)
            }
        })
    }));
    let app = NestFactory::create(&Empty::definition(), opts, Arc::new(MemoryHttpAdapter))
        .await
        .unwrap();
    assert_eq!(app.init().await.unwrap_err(), "temporary failure");
    assert!(driver.0.lock().unwrap().is_empty());
    app.init().await.unwrap();
    app.close().await.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        *driver.0.lock().unwrap(),
        ["micro", "clients", "close micro"]
    );
}

#[tokio::test]
async fn preload_is_cached_only_after_success_and_before_registration() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for fail_first in [false, true] {
        let driver = Arc::new(Driver::default());
        let mut opts = NestFactoryOptions::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let probe = driver.clone();
        opts.microservicesLoader = Some(Arc::new(move || {
            assert!(probe.0.lock().unwrap().is_empty());
            let first = count.fetch_add(1, Ordering::SeqCst) == 0;
            Box::pin(async move {
                if first && fail_first {
                    Err("preload".into())
                } else {
                    Ok(())
                }
            })
        }));
        let ms = driver.clone();
        opts.moduleLoaders.microservices = Some(Arc::new(move || {
            let module: Arc<dyn NativeMicroservicesModule> = ms.clone();
            Box::pin(async move { Ok(Some(module)) })
        }));
        let app = NestFactory::create(&Empty::definition(), opts, Arc::new(MemoryHttpAdapter))
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(driver.0.lock().unwrap().is_empty());
        app.init().await.unwrap();
        app.init().await.unwrap();
        app.close().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), if fail_first { 2 } else { 1 });
        assert_eq!(
            *driver.0.lock().unwrap(),
            ["micro", "clients", "close micro"]
        );
    }
}

#[tokio::test]
async fn field_injection_allocates_parent_without_bootstrap_overrides() {
    let app = NestFactory::createApplicationContext(&Automatic::definition(), Default::default())
        .await
        .unwrap();
    let owner = app
        .get(&InjectionToken::of::<AutoOwner>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<AutoOwner>()
        .unwrap();
    assert!(Arc::ptr_eq(
        &owner,
        &owner.observer.get().unwrap().0.upgrade().unwrap()
    ));
}

#[derive(Default)]
struct Driver(Mutex<Vec<&'static str>>);
impl Driver {
    fn event(&self, name: &'static str) -> StreamFuture {
        self.0.lock().unwrap().push(name);
        Box::pin(async { Ok(()) })
    }
}
impl NativeMicroservicesModule for Driver {
    fn register(
        &self,
        _: NestApplicationContext,
        _: Arc<nest_common::NestApplicationOptions>,
    ) -> StreamFuture {
        self.event("micro")
    }
    fn setupClients(&self, _: NestApplicationContext) -> StreamFuture {
        self.event("clients")
    }
    fn close(&self) -> StreamFuture {
        self.event("close micro")
    }
}
impl NativeWebSocketAdapter for Driver {
    fn rejectClients(&self) -> Result<(), String> {
        Ok(())
    }
    fn register(
        &self,
        _: NestApplicationContext,
        _: Arc<ApplicationConfig>,
        _: Arc<dyn AbstractHttpAdapter>,
    ) -> StreamFuture {
        self.event("socket")
    }
    fn acceptClients(&self) -> Result<(), String> {
        Ok(())
    }
    fn close(&self) -> StreamFuture {
        self.event("close socket")
    }
}
#[Module()]
#[derive(Default)]
struct Empty;
#[tokio::test]
async fn loaders_are_shared_across_concurrent_init_and_close() {
    let driver = Arc::new(Driver::default());
    let mut opts = NestFactoryOptions::default();
    let ws = driver.clone();
    opts.moduleLoaders.socket = Some(Arc::new(move || {
        ws.0.lock().unwrap().push("load socket");
        let adapter: Arc<dyn NativeWebSocketAdapter> = ws.clone();
        Box::pin(async move { Ok(Some(adapter)) })
    }));
    let ms = driver.clone();
    opts.moduleLoaders.microservices = Some(Arc::new(move || {
        ms.0.lock().unwrap().push("load micro");
        let module: Arc<dyn NativeMicroservicesModule> = ms.clone();
        Box::pin(async move { Ok(Some(module)) })
    }));
    let app = NestFactory::create(&Empty::definition(), opts, Arc::new(MemoryHttpAdapter))
        .await
        .unwrap();
    let (a, b) = tokio::join!(app.init(), app.init());
    a.unwrap();
    b.unwrap();
    app.close().await.unwrap();
    app.close().await.unwrap();
    let events = driver.0.lock().unwrap();
    for event in [
        "load socket",
        "load micro",
        "socket",
        "micro",
        "clients",
        "close socket",
        "close micro",
    ] {
        assert_eq!(
            events.iter().filter(|&&e| e == event).count(),
            1,
            "{events:?}"
        );
    }
    assert!(events.windows(2).any(|pair| pair == ["micro", "clients"]));
}
#[tokio::test]
async fn missing_and_broken_modules_are_distinct() {
    for result in [Ok(None), Err("broken driver".to_owned())] {
        let fail = result.is_err();
        let mut opts = NestFactoryOptions::default();
        opts.moduleLoaders.socket = Some(Arc::new(move || {
            let result = result.clone();
            Box::pin(async move { result })
        }));
        let app = NestFactory::create(&Empty::definition(), opts, Arc::new(MemoryHttpAdapter))
            .await
            .unwrap();
        assert_eq!(app.init().await.is_err(), fail);
        app.close().await.unwrap();
    }
}

#[tokio::test]
async fn direct_guard_can_be_replaced_by_a_different_closure() {
    use nest_core::guards::guards_consumer::{Guard, GuardFuture, GuardsConsumer};
    use nest_core::helpers::execution_context_host::ExecutionContextHost;
    let context = ContextOptions::default()
        .withContractDecorator::<dyn Fn(ExecutionContextHost) -> GuardFuture + Send + Sync>(|_| {
            Ok(Arc::new(|_| Box::pin(async { Ok(false) })))
        });
    let app = NestFactory::create(
        &Empty::definition(),
        NestFactoryOptions {
            context,
            ..Default::default()
        },
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    app.useGlobalGuards(vec![Arc::new(|_| Box::pin(async { Ok(true) }))]);
    let guard = app.getConfig().getGlobalGuards()[0]
        .downcast_ref::<Guard>()
        .unwrap()
        .clone();
    assert!(
        !GuardsConsumer
            .tryActivate(&[guard], vec![], None, None, None)
            .await
            .unwrap()
    );
    app.close().await.unwrap();
}

#[Injectable(scope = REQUEST)]
struct Scoped {
    #[Inject]
    observer: OnceLock<Arc<ScopedObserver>>,
}
#[Injectable(scope = TRANSIENT)]
struct ScopedObserver {
    #[Inject("INQUIRER")]
    parent: OnceLock<ForwardRef<Scoped>>,
}
#[Module(providers = [Scoped, ScopedObserver])]
#[derive(Default)]
struct Requests;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inquirer_property_stays_in_its_request() {
    use nest_core::injector::instance_wrapper::ContextId;
    let app = NestFactory::createApplicationContext(&Requests::definition(), Default::default())
        .await
        .unwrap();
    let first = ContextId::new();
    let second = ContextId::new();
    let token = InjectionToken::of::<Scoped>();
    let (a, b) = tokio::join!(
        app.resolve(&token, Some(first.clone()), None),
        app.resolve(&token, Some(second.clone()), None)
    );
    let a = a.unwrap().one().unwrap().downcast::<Scoped>().unwrap();
    let b = b.unwrap().one().unwrap().downcast::<Scoped>().unwrap();
    assert!(!Arc::ptr_eq(&a, &b));
    for owner in [&a, &b] {
        let parent = owner.observer.get().unwrap().parent.get().unwrap();
        assert!(Arc::ptr_eq(owner, &parent.get().unwrap()));
    }
    drop(first);
    assert!(
        a.observer
            .get()
            .unwrap()
            .parent
            .get()
            .unwrap()
            .get()
            .is_err()
    );
    assert!(
        b.observer
            .get()
            .unwrap()
            .parent
            .get()
            .unwrap()
            .get()
            .is_ok()
    );
}

#[derive(Default)]
struct NoMetadata;
#[Injectable]
impl NoMetadata {
    #[allow(dead_code)]
    fn new(_: Option<Arc<Source>>, _: usize) -> Self {
        Self
    }
}
struct Missing;
struct WithOptional;
#[Injectable]
impl WithOptional {
    fn new(value: Option<Arc<Missing>>) -> Self {
        assert!(value.is_none());
        Self
    }
}
#[Module(providers = [NoMetadata, WithOptional])]
#[derive(Default)]
struct Diagnostics;

#[tokio::test]
async fn diagnostic_names_and_warning_scope() {
    // Keep NEST_DEBUG and the process-wide logger isolated from concurrent tests.
    if std::env::var_os("NESTRS_DIAGNOSTIC_CHILD").is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "diagnostic_names_and_warning_scope",
                "--nocapture",
            ])
            .env("NESTRS_DIAGNOSTIC_CHILD", "1")
            .env("NEST_DEBUG", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    use nest_common::services::{LogEntry, Logger, LoggerService};
    #[derive(Default)]
    struct Capture(Mutex<Vec<String>>);
    impl LoggerService for Capture {
        fn write(&self, entry: LogEntry) {
            self.0.lock().unwrap().push(entry.message.to_string());
        }
    }
    let logger = Arc::new(Capture::default());
    Logger::overrideLogger(Some(logger.clone()));
    for _ in 0..2 {
        NestFactory::createApplicationContext(&Diagnostics::definition(), Default::default())
            .await
            .unwrap();
    }
    Logger::resetOverride();
    let logs = logger.0.lock().unwrap();
    // Nest uses Function.name for reflected classes, including the module.
    assert!(
        logs.iter().any(|line| line.contains("Looking for Missing in Diagnostics")),
        "{logs:?}"
    );
    assert!(
        logs.iter().any(|line| line.contains("Resolving dependency Missing in the WithOptional provider")),
        "{logs:?}"
    );
    assert_eq!(
        logs.iter()
            .filter(|line| line.contains("NoMetadata::new parameter 1"))
            .count(),
        2,
        "{logs:?}"
    );
}
