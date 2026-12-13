use crate::{
    unit_tests::support::executor::block_on,
    unit_tests::support::repl::{hook_server, server, text},
};
use std::{
    io::Cursor,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
#[test]
fn native_shell_processes_commands_and_closes_on_eof() {
    let counter = Arc::new(AtomicUsize::new(0));
    let mut s = hook_server(counter.clone());
    let mut output = vec![];
    s.run(Cursor::new("help\nunknown()\n.clear\n"), &mut output)
        .unwrap();
    let output = String::from_utf8(output).unwrap();
    assert!(output.contains("REPL initialized"));
    assert!(output.contains("resolve -"));
    assert!(output.contains("Error: unknown command"));
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    block_on(s.close()).unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}
#[test]
fn parse_supports_native_help_and_rejects_arbitrary_expressions() {
    let mut s = server();
    let help = text(block_on(s.execute(".help resolve")).unwrap());
    assert!(help.contains("Interface: resolve"));
    let help = text(block_on(s.execute(".help")).unwrap());
    assert!(help.contains(".exit"));
    assert!(block_on(s.execute("get(\"bad)")).is_err());
    assert!(block_on(s.execute("get(Service())")).is_err());
    assert!(block_on(s.execute("methods(get(KEY))")).is_ok());
    assert!(block_on(s.execute("get($(\"KEY\"))")).is_ok());
    assert!(block_on(s.execute("get('get(KEY)')")).is_err());
    assert!(block_on(s.execute("get(.exit())")).is_err());
    assert!(block_on(s.execute("get(KEY)")).is_ok());
    assert!(block_on(s.execute("get(Service,)")).is_err());
    block_on(s.close()).unwrap();
}

#[test]
fn blocking_console_runs_on_dedicated_thread_and_exit_stops_input() {
    use std::sync::Mutex;
    struct Capture(Arc<Mutex<Vec<std::thread::ThreadId>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().push(std::thread::current().id());
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let counter = Arc::new(AtomicUsize::new(0));
    let s = hook_server(counter.clone());
    let threads = Arc::new(Mutex::new(vec![]));
    let main = std::thread::current().id();
    let handle = s.runOnThread(Cursor::new(".exit()\nunknown\n"), Capture(threads.clone()));
    handle.join().unwrap().unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    let seen = threads.lock().unwrap();
    assert!(!seen.is_empty());
    assert!(seen.iter().all(|id| *id != main));
}

#[test]
fn clear_restores_root_providers_help_and_clears_retained_contexts() {
    let mut s = server();
    let root = s.context.app.selectedModuleKey();
    s.context.registerContext("saved", crate::ContextId::new());
    block_on(s.execute("select(ModuleB)")).unwrap();
    assert_ne!(s.context.app.selectedModuleKey(), root);
    block_on(s.execute(".clear")).unwrap();
    assert_eq!(s.context.app.selectedModuleKey(), root);
    assert!(s.context.context("saved").is_err());
    assert!(s.scope.contains_key("get"));
    assert!(block_on(s.execute("get(Service)")).is_ok());
    assert!(
        text(block_on(s.execute(".help")).unwrap())
            .contains("Display all available REPL native functions.")
    );
    block_on(s.close()).unwrap();
}
