use nest_common::{INestApplicationContext, LogEntry, LogLevel, Logger, LoggerService};
use nest_core::{Module, NestFactory, NestFactoryOptions};
use std::sync::{Arc, Mutex};

#[Module()]
#[derive(Default)]
struct Feature;

#[Module(imports=[Feature])]
#[derive(Default)]
struct Root;

#[derive(Default)]
struct Capture(Mutex<Vec<LogEntry>>);
impl LoggerService for Capture {
    fn write(&self, entry: LogEntry) {
        self.0.lock().unwrap().push(entry);
    }
}

// This integration test owns its process-wide Common logger.
#[tokio::test]
async fn context_override_flushes_existing_loggers_and_preserves_levels_across_threads() {
    let ctx = NestFactory::createApplicationContext(Root, NestFactoryOptions::embedded())
        .await
        .unwrap();
    let selected = ctx.select(Feature).await.unwrap();
    assert!(Arc::ptr_eq(ctx.container(), selected.container()));
    let logger = Logger::new("ExistingService");
    let captured = Arc::new(Capture::default());
    Logger::attachBuffer();
    logger.warn("buffered");
    ctx.flushLogsOnOverride();
    INestApplicationContext::useLoggerService(&ctx, captured.clone());
    INestApplicationContext::useLogLevels(&ctx, vec![LogLevel::Warn, LogLevel::Error]);
    logger.log("suppressed");
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| logger.error("worker"));
        }
    });
    ctx.useLogger(None);
    logger.error("disabled");
    let messages = captured.0.lock().unwrap().clone();
    assert_eq!(messages.len(), 9);
    assert_eq!(messages[0].level, LogLevel::Warn);
    assert_eq!(messages[0].message, "buffered");
    assert!(
        messages[1..]
            .iter()
            .all(|e| e.level == LogLevel::Error && e.context.as_deref() == Some("ExistingService"))
    );
    let strings = Arc::new(Mutex::new(Vec::new()));
    let output = strings.clone();
    ctx.useLogger(Some(Arc::new(move |message| {
        output.lock().unwrap().push(message.to_owned());
        Logger::global().error("recursive");
    })));
    logger.error("redirected");
    assert_eq!(strings.lock().unwrap().as_slice(), ["redirected"]);
    Logger::resetOverride();
    ctx.close(None).await.unwrap();

    let initial = Arc::new(Capture::default());
    let options = NestFactoryOptions {
        logger: Some(initial.clone()),
        bufferLogs: true,
        ..NestFactoryOptions::embedded()
    };
    let app = NestFactory::createApplicationContext(Root, options)
        .await
        .unwrap();
    logger.warn("after boot");
    assert!(initial.0.lock().unwrap().is_empty());
    app.flushLogs();
    let records = initial.0.lock().unwrap().clone();
    assert_eq!(
        records.first().unwrap().message,
        "Starting Nest application..."
    );
    assert_eq!(records.last().unwrap().message, "after boot");
    app.close(None).await.unwrap();
    Logger::resetOverride();
}
