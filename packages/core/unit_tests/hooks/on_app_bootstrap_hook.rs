use crate::{
    hooks::{HookPhase, on_app_bootstrap_hook::callModuleBootstrapHook},
    unit_tests::support::executor::block_on,
    unit_tests::support::lifecycle::*,
};
#[test]
fn calls_provider_and_module_in_order() {
    let log = Log::default();
    let module = fixture(HookPhase::Bootstrap, &log);
    block_on(callModuleBootstrapHook(&module)).unwrap();
    assert_eq!(*log.lock().unwrap(), vec!["provider", "module"]);
}
#[test]
fn failure_stops_startup_before_module_hook() {
    let log = Log::default();
    let module = fixture(HookPhase::Bootstrap, &log);
    add(
        &module,
        "broken",
        HookPhase::Bootstrap,
        fail("startup error"),
    );
    assert_eq!(
        block_on(callModuleBootstrapHook(&module)).unwrap_err(),
        "startup error"
    );
    assert_eq!(*log.lock().unwrap(), vec!["provider"]);
}

#[test]
fn bare_executor_keeps_started_bootstrap_peers_alive() {
    use std::{
        sync::{Arc, mpsc},
        time::Duration,
    };
    let log = Log::default();
    let module = fixture(HookPhase::Bootstrap, &log);
    let gate = Arc::new(tokio::sync::Notify::new());
    let wait = gate.clone();
    let (send, recv) = mpsc::channel();
    add(
        &module,
        "peer",
        HookPhase::Bootstrap,
        Arc::new(move |_, _| {
            let wait = wait.clone();
            let send = send.clone();
            Box::pin(async move {
                wait.notified().await;
                send.send(()).unwrap();
                Ok(())
            })
        }),
    );
    add(&module, "bad", HookPhase::Bootstrap, fail("rejected"));
    assert_eq!(
        block_on(callModuleBootstrapHook(&module)).unwrap_err(),
        "rejected"
    );
    gate.notify_one();
    recv.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(*log.lock().unwrap(), ["provider"]);
}
