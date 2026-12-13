use nest_common::{LogLevel, LoggerService};
use nest_testing::{CapturedLog, CapturedLogFilter, CapturingLogger};
use serde_json::json;

#[test]
fn capture_includes_stack_params_context_and_original_args() {
    let l = CapturingLogger::default();
    let args = vec![
        json!("failed"),
        json!({"id":7,"payload":[1]}),
        json!("trace"),
        json!("API"),
    ];
    l.writeArgs(LogLevel::Fatal, args.clone());
    let entry = l
        .assertLogged(CapturedLogFilter {
            message: Some("ail".into()),
            context: Some("API".into()),
            params: [("id".into(), json!(7))].into_iter().collect(),
            level: Some(LogLevel::Fatal),
        })
        .unwrap();
    assert_eq!(entry.args, args);
    assert_eq!(entry.stack.as_deref(), Some("trace"));
    l.assertNotLogged(CapturedLogFilter {
        context: Some("AP".into()),
        ..Default::default()
    })
    .unwrap();
    l.setLogLevels(vec![LogLevel::Error]);
    l.debug("filtered");
    assert_eq!(l.entries().len(), 1);
}

#[test]
fn capture_snapshots_allow_reentrant_filters_and_concurrent_writes() {
    let l = CapturingLogger::default();
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                for i in 0..10 {
                    l.log(i)
                }
            });
        }
    });
    assert_eq!(l.entries().len(), 80);
    let diagnostic = l.assertNotLogged(CapturedLogFilter::default()).unwrap_err();
    assert!(diagnostic.contains("30 earlier entries omitted"));
    let entries = l.filter(|_: &CapturedLog| {
        l.clear();
        true
    });
    assert_eq!(entries.len(), 80);
    assert!(l.entries().is_empty());
}
