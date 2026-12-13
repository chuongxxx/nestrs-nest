use crate::repl::repl_logger::ReplLogger;
use std::sync::{Arc, Mutex};
#[test]
fn logger_suppresses_only_http_contexts() {
    let log = Arc::new(Mutex::new(vec![]));
    let sink = log.clone();
    let logger = ReplLogger::new(Arc::new(move |s| sink.lock().unwrap().push(s.to_owned())));
    for name in ["RoutesResolver", "RouterExplorer", "NestApplication"] {
        logger.log("ignored", Some(name));
    }
    logger.log("visible", Some("Module"));
    logger.log("no context", None);
    logger.error("error");
    assert_eq!(*log.lock().unwrap(), ["[Module] visible", "no context", "error"]);
}
