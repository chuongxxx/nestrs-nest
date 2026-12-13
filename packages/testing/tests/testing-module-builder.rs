#![allow(non_snake_case)]

use nest_core::{
    Injectable, Module,
    injector::instance_wrapper::{InjectionToken, Instance},
    interfaces::module_definition_interface::NativeModule,
};
use nest_testing::{Test, TestingModuleOptions};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[derive(Default)]
#[Injectable]
struct Dependency(&'static str);

struct Unregistered(&'static str);

struct Subject {
    message: String,
    initialized: AtomicBool,
}

#[Injectable]
impl Subject {
    #[Inject]
    fn new(dependency: Arc<Dependency>, mock: Arc<Unregistered>) -> Self {
        Self {
            message: format!("{} {}", dependency.0, mock.0),
            initialized: AtomicBool::new(false),
        }
    }

    fn onModuleInit(&self) {
        self.initialized.store(true, Ordering::Relaxed);
    }
}

#[derive(Default)]
#[Module(providers = [Dependency, Subject])]
struct Root;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overrides_real_providers_and_mocks_missing_tokens_before_initialization() {
    let count = Arc::new(AtomicUsize::new(0));
    let capture = Arc::new(nest_testing::CapturingLogger::default());
    let builder = Test::createTestingModule(Root::definition())
        .setLoggerService(capture.clone())
        .overrideProvider(InjectionToken::of::<Dependency>())
        .useValue(Arc::new(Dependency("override")))
        .useMocker({
            let count = count.clone();
            Arc::new(move |token| {
                count.fetch_add(1, Ordering::Relaxed);
                (token == &InjectionToken::of::<Unregistered>())
                    .then(|| Arc::new(Unregistered("mock")) as Instance)
            })
        })
        .setWorkers(2);
    let testing = builder
        .compile(TestingModuleOptions::default())
        .await
        .unwrap();
    capture
        .assertLogged(nest_testing::CapturedLogFilter {
            context: Some("Testing".into()),
            message: Some("Root dependencies initialized".into()),
            ..Default::default()
        })
        .unwrap();
    let result = testing.get(&InjectionToken::of::<Subject>(), None).unwrap();
    let subject = result.one().unwrap().downcast::<Subject>().unwrap();
    assert_eq!(subject.message, "override mock");
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert!(!subject.initialized.load(Ordering::Relaxed));
    let app = testing.createNestApplication();
    assert_eq!(app.getHttpAdapter().getType(), "node");
    app.init().await.unwrap();
    assert!(subject.initialized.load(Ordering::Relaxed));
    app.close().await.unwrap();
}

#[derive(Default)]
#[Module(providers=[Dependency])]
struct First;
#[derive(Default)]
#[Module]
struct Second;
#[derive(Default)]
#[Module(imports=[First])]
struct Parent;

#[tokio::test]
async fn last_module_override_wins_and_decorator_reaches_the_container() {
    let seen = Arc::new(AtomicBool::new(false));
    let capture = seen.clone();
    let module = Test::createTestingModule(Parent::definition())
        .withModuleIdGeneratorAlgorithm(nest_testing::ModuleIdGeneratorAlgorithm::Reference)
        .instrument(Arc::new(move |v| {
            if v.is::<Dependency>() {
                capture.store(true, Ordering::Relaxed);
            }
            Ok(v)
        }))
        .overrideModule(First::definition())
        .useModule(Second::definition())
        .overrideModule(First::definition())
        .useModule(First::definition())
        .compile(Default::default())
        .await
        .unwrap();
    assert!(
        module
            .get(&InjectionToken::of::<Dependency>(), None)
            .is_ok()
    );
    assert!(seen.load(Ordering::Relaxed));
    module.close(None).await.unwrap();
}
