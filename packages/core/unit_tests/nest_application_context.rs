use crate::{
    NestFactory, NestFactoryOptions,
    hooks::{HookCallback, NativeLifecycle},
    injector::{
        instance_wrapper::{
            DependencySpec, InjectionToken, Instance, NativeConstructor, Provider, Scope,
        },
        module::ProviderRegistration,
    },
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
    unit_tests::support::executor::block_on,
};
use std::sync::{Arc, Mutex};
#[derive(Default)]
struct Root;
#[derive(Default)]
struct Child;
fn callback(log: &Arc<Mutex<Vec<String>>>, name: String) -> HookCallback {
    let log = log.clone();
    Arc::new(move |_, signal| {
        let log = log.clone();
        let name = name.clone();
        Box::pin(async move {
            log.lock().unwrap().push(if let Some(s) = signal {
                format!("{name}:{s}")
            } else {
                name
            });
            Ok(())
        })
    })
}
fn lifecycle(log: &Arc<Mutex<Vec<String>>>, name: &str) -> NativeLifecycle {
    NativeLifecycle {
        onModuleInit: Some(callback(log, format!("init:{name}"))),
        onApplicationBootstrap: Some(callback(log, format!("boot:{name}"))),
        onModuleDestroy: Some(callback(log, format!("destroy:{name}"))),
        beforeApplicationShutdown: Some(callback(log, format!("before:{name}"))),
        onApplicationShutdown: Some(callback(log, format!("shutdown:{name}"))),
    }
}
#[test]
fn lifecycle_module_and_dependency_order_and_shutdown_single_flight() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut child = ModuleMetadata::new::<Child>("Child");
    child.module = child.module.with_lifecycle(lifecycle(&log, "child"));
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.module = root.module.with_lifecycle(lifecycle(&log, "root"));
    root.imports.push(ModuleDefinition::static_module(child));
    let a = NativeProvider::value(InjectionToken::named("A"), "A", Arc::new(1usize))
        .with_lifecycle(lifecycle(&log, "A"));
    let b = NativeProvider::new(ProviderRegistration::custom(
        InjectionToken::named("B"),
        "B",
        Provider::Factory {
            inject: vec![InjectionToken::named("A")],
        },
    ))
    .with_constructor(NativeConstructor::sync(
        vec![DependencySpec::required(InjectionToken::named("A"))],
        |args| Ok(args[0].clone().unwrap()),
    ))
    .with_lifecycle(lifecycle(&log, "B"));
    root.providers = vec![b, a];
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        NestFactoryOptions::default(),
    ))
    .unwrap();
    assert!(app.isInitialized());
    assert_eq!(
        &log.lock().unwrap()[..8],
        [
            "init:child",
            "init:A",
            "init:B",
            "init:root",
            "boot:child",
            "boot:A",
            "boot:B",
            "boot:root"
        ]
    );
    app.useSingleShutdown().unwrap();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| block_on(app.close(Some("SIGTERM".into()))).unwrap());
        }
    });
    let expected = [
        "destroy:B",
        "destroy:A",
        "destroy:root",
        "destroy:child",
        "before:B:SIGTERM",
        "before:A:SIGTERM",
        "before:root:SIGTERM",
        "before:child:SIGTERM",
        "shutdown:B:SIGTERM",
        "shutdown:A:SIGTERM",
        "shutdown:root:SIGTERM",
        "shutdown:child:SIGTERM",
    ];
    assert_eq!(&log.lock().unwrap()[8..], expected);
}
#[test]
fn preview_does_not_construct_user_factory() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers.push(
        NativeProvider::new(ProviderRegistration::class::<String>(
            "Never",
            Scope::DEFAULT,
            None,
        ))
        .with_constructor(NativeConstructor::sync(
            vec![],
            |_| -> Result<Instance, String> { panic!("preview should not construct user factory") },
        )),
    );
    let mut options = NestFactoryOptions::embedded();
    options.context.preview = true;
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        options,
    ))
    .unwrap();
    assert!(app.get(&InjectionToken::of::<String>(), None).is_err());
    assert!(block_on(app.resolve(&InjectionToken::of::<String>(), None, None)).is_err());
}

#[test]
fn logger_buffer_flushes_to_override_and_is_app_local() {
    use crate::nest_application_context::LoggerOptions;
    let previous = Arc::new(Mutex::new(Vec::<String>::new()));
    let old = previous.clone();
    let mut options = NestFactoryOptions::default();
    options.context.logger = LoggerOptions {
        sink: Some(Arc::new(move |msg| {
            old.lock().unwrap().push(msg.to_owned())
        })),
        bufferLogs: true,
        autoFlushLogs: true,
    };
    options.context.preview = true;
    let definition = ModuleDefinition::static_module(ModuleMetadata::new::<Root>("Root"));
    let first = block_on(NestFactory::createApplicationContext(
        &definition,
        options.clone(),
    ))
    .unwrap();
    let second = block_on(NestFactory::createApplicationContext(&definition, options)).unwrap();
    assert!(previous.lock().unwrap().is_empty());
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = captured.clone();
    first.useLocalLogger(Some(Arc::new(move |msg| {
        sink.lock().unwrap().push(msg.to_owned())
    })));
    let messages = captured.lock().unwrap().clone();
    assert_eq!(messages.len(), 6);
    assert!(messages[0].contains("Starting Nest"));
    assert_eq!(messages[1], "Root dependencies initialized");
    assert_eq!(
        &messages[2..],
        &[
            "[WARN] ------------------------------------------------",
            "[WARN] Application is running in the PREVIEW mode!",
            "[WARN] Providers/controllers will not be instantiated.",
            "[WARN] ------------------------------------------------",
        ]
    );
    first.flushLogs();
    assert_eq!(captured.lock().unwrap().len(), 6);
    assert!(previous.lock().unwrap().is_empty());
    second.flushLogs();
    assert_eq!(*previous.lock().unwrap(), messages);
}

#[test]
fn logger_flushes_failed_bootstrap_before_context_is_returned() {
    use crate::nest_application_context::LoggerOptions;
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers.push(
        NativeProvider::new(ProviderRegistration::class::<String>(
            "broken",
            Scope::DEFAULT,
            None,
        ))
        .with_constructor(NativeConstructor::sync(
            vec![DependencySpec::required(InjectionToken::named("missing"))],
            |_| unreachable!(),
        )),
    );
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = captured.clone();
    let mut options = NestFactoryOptions::embedded();
    options.context.logger = LoggerOptions {
        sink: Some(Arc::new(move |msg| {
            sink.lock().unwrap().push(msg.to_owned())
        })),
        bufferLogs: true,
        autoFlushLogs: true,
    };
    assert!(
        block_on(NestFactory::createApplicationContext(
            &ModuleDefinition::static_module(root),
            options
        ))
        .is_err()
    );
    let log = captured.lock().unwrap();
    assert_eq!(log.len(), 2);
    assert!(log[1].contains("missing"));
}

#[test]
fn logger_concurrent_flush_is_once_and_sink_may_reenter() {
    use crate::nest_application_context::{ApplicationLogger, LoggerOptions};
    let logger = Arc::new(ApplicationLogger::new(&LoggerOptions {
        bufferLogs: true,
        autoFlushLogs: false,
        ..Default::default()
    }));
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let weak = Arc::downgrade(&logger);
    let sink = captured.clone();
    logger.useLogger(Some(Arc::new(move |msg| {
        sink.lock().unwrap().push(msg.to_owned());
        if msg == "start" {
            weak.upgrade().unwrap().log("reentrant");
        }
    })));
    logger.log("start");
    std::thread::scope(|s| {
        for i in 0..8 {
            let logger = &logger;
            s.spawn(move || {
                logger.log(format!("worker-{i}"));
            });
        }
    });
    assert!(captured.lock().unwrap().is_empty());
    logger.flushLogsOnOverride();
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| logger.flushLogs());
        }
    });
    let messages = captured.lock().unwrap();
    assert_eq!(messages.len(), 10);
    assert_eq!(messages[0], "start");
    assert_eq!(messages[9], "reentrant");
    assert_eq!(
        messages
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        10
    );
}

#[test]
fn resetting_selected_module_returns_original_root_not_internal_core() {
    let child = ModuleDefinition::static_module(ModuleMetadata::new::<Child>("Child"));
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.imports.push(child.clone());
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        Default::default(),
    ))
    .unwrap();
    let original = app.selectedModuleKey();
    let mut selected = block_on(app.select(&child)).unwrap();
    assert_ne!(selected.selectedModuleKey(), original);
    selected.selectContextModule();
    assert_eq!(selected.selectedModuleKey(), original);
    block_on(app.close(None)).unwrap();
}

#[test]
fn factory_tears_down_constructed_resources_when_init_hook_fails() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut root = ModuleMetadata::new::<Root>("Root");
    let mut hooks = lifecycle(&log, "root");
    hooks.onModuleInit = Some(Arc::new(|_, _| {
        Box::pin(async { Err("init failed".into()) })
    }));
    root.module = root.module.with_lifecycle(hooks);
    let result = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        Default::default(),
    ));
    assert_eq!(result.err().as_deref(), Some("init failed"));
    assert_eq!(
        *log.lock().unwrap(),
        ["destroy:root", "before:root", "shutdown:root"]
    );
}

#[test]
fn factory_accepts_metadata_and_awaits_async_root_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let mut root = ModuleMetadata::new::<Root>("AppModule");
    root.providers.push(NativeProvider::value(
        "answer".into(),
        "answer",
        Arc::new(42u32),
    ));
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let direct = block_on(NestFactory::createApplicationContext(
        root.clone(),
        Default::default(),
    ))
    .unwrap();
    let deferred = block_on(NestFactory::createApplicationContext(
        async move {
            count.fetch_add(1, Ordering::SeqCst);
            Ok::<_, String>(root)
        },
        Default::default(),
    ))
    .unwrap();
    for app in [direct, deferred] {
        let value = app
            .get(&InjectionToken::named("answer"), None)
            .unwrap()
            .one()
            .unwrap();
        assert_eq!(*value.downcast::<u32>().unwrap(), 42);
        block_on(app.close(None)).unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn nest_shutdown_logs_hook_errors_stops_on_dispose_and_restarts() {
    use std::sync::atomic::{AtomicBool, Ordering};
    assert!(NestFactoryOptions::standalone().abortOnError);
    assert!(NestFactoryOptions::default().abortOnError);
    assert!(!NestFactoryOptions::embedded().abortOnError);
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut root = ModuleMetadata::new::<Root>("Root");
    let mut hooks = lifecycle(&log, "root");
    let first = AtomicBool::new(true);
    hooks.onModuleDestroy = Some(Arc::new(move |_, _| {
        let fail = first.swap(false, Ordering::SeqCst);
        Box::pin(async move { if fail { Err("stop".into()) } else { Ok(()) } })
    }));
    root.module = root.module.with_lifecycle(hooks);
    let app = block_on(NestFactory::createApplicationContext(
        root,
        Default::default(),
    ))
    .unwrap();
    log.lock().unwrap().clear();
    block_on(app.close(None)).unwrap();
    assert_eq!(*log.lock().unwrap(), ["before:root", "shutdown:root"]);
    log.lock().unwrap().clear();
    let result = block_on(app.closeWithDisposer(None, || async { Err("dispose".into()) }));
    assert_eq!(result, Err("dispose".into()));
    assert_eq!(*log.lock().unwrap(), ["before:root"]);
    log.lock().unwrap().clear();
    for signal in ["A", "B"] {
        block_on(app.close(Some(signal.into()))).unwrap();
    }
    assert_eq!(
        *log.lock().unwrap(),
        [
            "before:root:A",
            "shutdown:root:A",
            "before:root:B",
            "shutdown:root:B"
        ]
    );
}

#[tokio::test]
async fn manual_close_does_not_invoke_signal_exit_callback() {
    use crate::hooks::shutdown_signals::ShutdownSignal;
    let app = NestFactory::createApplicationContext(
        ModuleMetadata::new::<Root>("Root"),
        Default::default(),
    )
    .await
    .unwrap();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let join = app
        .enableShutdownHooksWithExit(&[ShutdownSignal::Interrupt], move |code| {
            let _ = sender.send(code);
        })
        .unwrap();
    app.close(None).await.unwrap();
    join.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(2), receiver)
            .await
            .unwrap()
            .is_err()
    );
}

#[test]
fn automatic_shutdown_and_factory_abort_are_process_local() {
    use crate::hooks::shutdown_signals::terminate_after_shutdown;
    const FLAG: &str = "NESTRS_TEST_CHILD_EXIT_MODE";
    if let Ok(mode) = std::env::var(FLAG) {
        match mode.as_str() {
            "signal" => terminate_after_shutdown("SIGINT", Ok(())),
            "error" => terminate_after_shutdown("SIGINT", Err("dispose failed".into())),
            "abort" => {
                let mut root = ModuleMetadata::new::<Root>("Root");
                root.providers.push(NativeProvider::new(ProviderRegistration::class::<Child>(
                    "broken", Scope::DEFAULT, None
                )).with_constructor(NativeConstructor::sync(
                    vec![DependencySpec::required(InjectionToken::named("missing"))],
                    |_| unreachable!(),
                )));
                eprintln!("starting invalid module");
                let _ = block_on(NestFactory::createApplicationContext(root, Default::default()));
            }
            _ => unreachable!(),
        }
        panic!("shutdown must terminate the child");
    }
    for mode in ["signal", "error", "abort"] {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["automatic_shutdown_and_factory_abort_are_process_local", "--nocapture"])
            .env(FLAG, mode)
            .output().unwrap();
        let log = String::from_utf8_lossy(&child.stderr);
        match mode {
            "error" => assert_eq!(child.status.code(), Some(1), "{log}"),
            "signal" => {
                #[cfg(windows)]
                assert_eq!(child.status.code(), Some(1), "{log}");
                #[cfg(unix)]
                assert_eq!(std::os::unix::process::ExitStatusExt::signal(&child.status), Some(libc::SIGINT));
            }
            _ => {
                assert!(log.contains("starting invalid module"), "{log}");
                assert!(!child.status.success() && child.status.code() != Some(101), "{log}");
                #[cfg(unix)]
                assert_eq!(std::os::unix::process::ExitStatusExt::signal(&child.status), Some(libc::SIGABRT));
            }
        }
    }
}
