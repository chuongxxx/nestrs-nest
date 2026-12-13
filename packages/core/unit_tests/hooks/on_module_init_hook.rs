use crate::{
    hooks::{HookPhase, on_module_init_hook::callModuleInitHook},
    unit_tests::support::executor::block_on,
    unit_tests::support::lifecycle::*,
};
#[test]
fn calls_provider_and_module_in_order() {
    let log = Log::default();
    let module = fixture(HookPhase::Init, &log);
    block_on(callModuleInitHook(&module)).unwrap();
    assert_eq!(*log.lock().unwrap(), vec!["provider", "module"]);
}
#[test]
fn failure_stops_startup_before_module_hook() {
    let log = Log::default();
    let module = fixture(HookPhase::Init, &log);
    add(&module, "broken", HookPhase::Init, fail("startup error"));
    assert_eq!(
        block_on(callModuleInitHook(&module)).unwrap_err(),
        "startup error"
    );
    assert_eq!(*log.lock().unwrap(), vec!["provider"]);
}

#[tokio::test]
async fn rejected_startup_does_not_cancel_started_peers_or_start_the_module() {
    use std::{sync::Arc, time::Duration};
    for phase in [HookPhase::Init, HookPhase::Bootstrap] {
        let log = Log::default();
        let module = fixture(phase, &log);
        let release = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(tokio::sync::Notify::new());
        let gate = release.clone();
        let done = finished.clone();
        add(&module, "blocked", phase, Arc::new(move |_,_| {
            let gate = gate.clone();
            let done = done.clone();
            Box::pin(async move {
                gate.notified().await;
                done.notify_one();
                Ok(())
            })
        }));
        add(&module, "failed", phase, fail("rejected"));
        let result = tokio::time::timeout(Duration::from_secs(3),
            crate::hooks::call_module(&module, phase, None)).await.unwrap();
        assert_eq!(result.unwrap_err(), "rejected");
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(3), finished.notified()).await.unwrap();
        assert_eq!(*log.lock().unwrap(), ["provider"]);
    }
}
