use cache_manager::{CACHE_MANAGER, CacheManager, CacheModule, CacheModuleOptions, CacheOptions};
use event_emitter::{EventEmitter2, EventEmitterModule, EventEmitterReadinessWatcher};
use nest_core::{
    Module, NestApplicationContext, NestFactory, injector::instance_wrapper::InjectionToken,
    interfaces::module_definition_interface::AsyncModuleOptions,
};
use schedule::{
    ScheduleModule, ScheduleModuleOptions, ScheduleModuleOptionsPatch, Scheduler,
    SchedulerRegistry, schedule_constants::SCHEDULE_MODULE_OPTIONS,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Settings(u64);

#[derive(Default)]
#[Module(
    providers = [{ provide: Settings, useValue: Settings(123_000) }],
    exports = [Settings],
)]
struct SettingsModule;

#[derive(Default)]
#[Module(imports = [
    CacheModule::registerAsync({
        imports: [SettingsModule],
        inject: [Settings],
        useFactory: |settings: Arc<Settings>| CacheOptions {
            ttl: Some(settings.0),
            ..Default::default()
        },
    }),
    ScheduleModule::forRootAsync(AsyncModuleOptions::useFactory(vec![], |_| async {
        Ok(ScheduleModuleOptionsPatch { cron_jobs: Some(false), ..Default::default() })
    })),
    EventEmitterModule::forRoot(None),
])]
struct AppModule;

#[derive(Default)]
#[Module(imports = [
    CacheModule::register(CacheModuleOptions::default().global(true)),
    ScheduleModule::forRoot(None),
])]
struct SyncAppModule;

fn get<T: Send + Sync + 'static>(app: &NestApplicationContext) -> Arc<T> {
    app.get(&InjectionToken::of::<T>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast()
        .unwrap()
}

#[tokio::test]
async fn primary_crates_import_and_run_through_core() {
    let app = NestFactory::createApplicationContext(AppModule, Default::default())
        .await
        .unwrap();
    let cache = get::<CacheManager>(&app);
    let named_cache = app
        .get(&InjectionToken::named(CACHE_MANAGER), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<CacheManager>()
        .unwrap();
    assert!(Arc::ptr_eq(&cache, &named_cache));
    assert_eq!(cache.options().ttl, Some(123_000));
    cache.set("example", 42, None).await.unwrap();
    assert!(cache.get("example").await.unwrap().is_some());

    let emitter = get::<EventEmitter2>(&app);
    let ready = get::<EventEmitterReadinessWatcher>(&app);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = ready_tx.send(ready.as_ref().clone().waitUntilReady());
    });
    tokio::time::timeout(Duration::from_secs(2), ready_rx)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    emitter.on("example", |_| Ok(()));
    assert_eq!(emitter.emit("example", vec![]).unwrap(), 1);

    let scheduler = get::<Scheduler>(&app);
    let schedule_options = app
        .get(&InjectionToken::named(SCHEDULE_MODULE_OPTIONS), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<ScheduleModuleOptions>()
        .unwrap();
    assert!(!schedule_options.cron_jobs);
    assert!(schedule_options.intervals && schedule_options.timeouts);
    let registry = get::<Mutex<SchedulerRegistry>>(&app);
    scheduler
        .interval("example", Duration::from_secs(3600), || async {})
        .unwrap();
    assert_eq!(registry.lock().unwrap().getIntervals(), ["example"]);
    app.close(None).await.unwrap();
    assert!(registry.lock().unwrap().getIntervals().is_empty());
    assert_eq!(emitter.listener_count("example"), 0);
}

#[tokio::test]
async fn synchronous_registrations_can_be_imported() {
    let app = NestFactory::createApplicationContext(SyncAppModule, Default::default())
        .await
        .unwrap();
    let _cache = get::<CacheManager>(&app);
    let _registry = get::<Mutex<SchedulerRegistry>>(&app);
    app.close(None).await.unwrap();
}
