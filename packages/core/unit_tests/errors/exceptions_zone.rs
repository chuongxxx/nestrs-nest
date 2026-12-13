use crate::{
    errors::{exception_handler::ExceptionHandler, exceptions_zone::ExceptionsZone},
    unit_tests::support::executor::block_on,
};
use std::sync::{Arc, Mutex};
#[test]
fn exception_zone_logs_flushes_and_tears_down_in_order() {
    let events = Arc::new(Mutex::new(vec![]));
    let sink = events.clone();
    let zone = ExceptionsZone::new(ExceptionHandler::new(Arc::new(move |e| {
        sink.lock().unwrap().push(e.to_owned())
    })));
    let result = zone.run(
        || Err::<(), _>("failure"),
        |_| events.lock().unwrap().push("teardown".into()),
        Some(|| events.lock().unwrap().push("flush".into())),
    );
    assert_eq!(result, Err("failure"));
    assert_eq!(*events.lock().unwrap(), ["failure", "flush", "teardown"]);
    events.lock().unwrap().clear();
    assert_eq!(
        block_on(zone.asyncRun(
            || async { Ok::<_, String>(7) },
            |_| panic!("teardown"),
            Some(|| panic!("flush"))
        )),
        Ok(7)
    );
    assert!(events.lock().unwrap().is_empty());
    let _ = block_on(zone.asyncRun(
        || async { Err::<(), _>("async error") },
        |_| events.lock().unwrap().push("teardown".into()),
        None::<fn()>,
    ));
    assert_eq!(*events.lock().unwrap(), ["async error", "teardown"]);
}

#[test]
fn default_teardown_exits_after_logging_and_flushing() {
    const FLAG: &str = "NESTRS_TEST_ZONE_CHILD";
    if let Ok(mode) = std::env::var(FLAG) {
        let zone = ExceptionsZone::default();
        let flush = || eprintln!("zone-flushed");
        if mode == "sync" {
            let _ = zone.runOrExit(|| Err::<(), _>("zone-failure"), Some(flush));
        } else {
            let _ = block_on(
                zone.asyncRunOrExit(|| async { Err::<(), _>("zone-failure") }, Some(flush)),
            );
        }
        panic!("default teardown returned");
    }
    for mode in ["sync", "async"] {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "default_teardown_exits_after_logging_and_flushing",
                "--nocapture",
            ])
            .env(FLAG, mode)
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(1));
        let log = String::from_utf8_lossy(&child.stderr);
        assert!(log.find("zone-failure").unwrap() < log.find("zone-flushed").unwrap());
    }
}

#[test]
fn unwinding_callbacks_flush_before_teardown_in_both_zones() {
    for asynchronous in [false, true] {
        let events = Arc::new(Mutex::new(Vec::new()));
        let log = events.clone();
        let zone = ExceptionsZone::new(ExceptionHandler::new(Arc::new(move |_| {
            log.lock().unwrap().push("log")
        })));
        let flush = || events.lock().unwrap().push("flush");
        let teardown = |_: &String| events.lock().unwrap().push("teardown");
        let result: Result<(), String> = if asynchronous {
            block_on(zone.asyncRunCatching(|| async { panic!("boom") }, teardown, Some(flush)))
        } else {
            zone.runCatching(|| panic!("boom"), teardown, Some(flush))
        };
        assert!(result.is_err());
        assert_eq!(*events.lock().unwrap(), ["log", "flush", "teardown"]);
    }
}
