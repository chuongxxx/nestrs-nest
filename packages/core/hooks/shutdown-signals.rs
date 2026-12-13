//! Native signal subscriptions. Automatic hooks terminate after teardown.
pub use nest_common::contracts::shutdown_signal::ShutdownSignal;
use std::{future::Future, pin::Pin};
pub fn defaultShutdownSignals() -> Vec<ShutdownSignal> {
    #[cfg(unix)]
    {
        // Only catchable shutdown notifications are installed by default.
        // Fatal synchronous faults (SIGSEGV, SIGILL, ...) are not safe Rust
        // application lifecycle events and are intentionally not intercepted.
        vec![
            ShutdownSignal::Hangup,
            ShutdownSignal::Interrupt,
            ShutdownSignal::Quit,
            ShutdownSignal::User2,
            ShutdownSignal::Terminate,
        ]
    }
    #[cfg(not(unix))]
    {
        vec![ShutdownSignal::Interrupt]
    }
}
type Listener = Pin<Box<dyn Future<Output = Result<String, String>> + Send>>;
/// Listeners are registered before returning on Unix/Windows, so a caller can
/// finish startup before polling the wait future. Dropping releases listeners;
/// Tokio's process-global signal handler installation cannot be undone.
pub struct ShutdownSubscription {
    listeners: Vec<Listener>,
}
impl ShutdownSubscription {
    pub fn new(signals: &[ShutdownSignal]) -> Result<Self, String> {
        if signals.is_empty() {
            return Err("no shutdown signals selected".into());
        }
        tokio::runtime::Handle::try_current()
            .map_err(|_| "shutdown signals require a Tokio runtime")?;
        let mut listeners = Vec::new();
        let mut seen = Vec::new();
        for &kind in signals {
            if seen.contains(&kind) {
                continue;
            }
            seen.push(kind);
            listeners.push(register(kind)?);
        }
        Ok(Self { listeners })
    }
    pub async fn wait(self) -> Result<String, String> {
        let (result, _, _) = futures_util::future::select_all(self.listeners).await;
        result
    }
}
#[cfg(unix)]
fn register(kind: ShutdownSignal) -> Result<Listener, String> {
    use tokio::signal::unix::{SignalKind, signal};
    let signal_kind = match kind {
        ShutdownSignal::Interrupt => SignalKind::interrupt(),
        ShutdownSignal::Terminate => SignalKind::terminate(),
        ShutdownSignal::Hangup => SignalKind::hangup(),
        ShutdownSignal::Quit => SignalKind::quit(),
        ShutdownSignal::User1 => SignalKind::user_defined1(),
        ShutdownSignal::User2 => SignalKind::user_defined2(),
        ShutdownSignal::Break => return Err("SIGBREAK is not supported on Unix".into()),
    };
    let mut listener = signal(signal_kind).map_err(|e| e.to_string())?;
    Ok(Box::pin(async move {
        listener
            .recv()
            .await
            .ok_or_else(|| "shutdown signal listener closed".to_owned())?;
        Ok(kind.name().to_owned())
    }))
}
#[cfg(windows)]
fn register(kind: ShutdownSignal) -> Result<Listener, String> {
    match kind {
        ShutdownSignal::Interrupt => {
            let mut listener = tokio::signal::windows::ctrl_c().map_err(|e| e.to_string())?;
            Ok(Box::pin(async move {
                listener
                    .recv()
                    .await
                    .ok_or_else(|| "shutdown signal listener closed".to_owned())?;
                Ok(kind.name().to_owned())
            }))
        }
        ShutdownSignal::Break => {
            let mut listener = tokio::signal::windows::ctrl_break().map_err(|e| e.to_string())?;
            Ok(Box::pin(async move {
                listener
                    .recv()
                    .await
                    .ok_or_else(|| "shutdown signal listener closed".to_owned())?;
                Ok(kind.name().to_owned())
            }))
        }
        _ => Err("unsupported Windows shutdown signal".into()),
    }
}
#[cfg(not(any(unix, windows)))]
fn register(kind: ShutdownSignal) -> Result<Listener, String> {
    if kind != ShutdownSignal::Interrupt {
        return Err("unsupported shutdown signal".into());
    }
    Ok(Box::pin(async {
        tokio::signal::ctrl_c().await.map_err(|e| e.to_string())?;
        Ok("SIGINT".into())
    }))
}

/// One application-wide shutdown decision. Repeated registration installs only
/// new signals, and every returned join observes the same outcome. Manual close
/// disarms waiting listeners without interrupting a signal-triggered close.
struct AutomaticShutdownState {
    registered: Vec<ShutdownSignal>,
    triggered: bool,
    cancel: tokio::sync::watch::Sender<bool>,
    outcome: tokio::sync::watch::Sender<Option<Result<(), String>>>,
}
impl Default for AutomaticShutdownState {
    fn default() -> Self {
        Self {
            registered: Vec::new(),
            triggered: false,
            cancel: tokio::sync::watch::channel(false).0,
            outcome: tokio::sync::watch::channel(None).0,
        }
    }
}
#[derive(Default)]
pub(crate) struct AutomaticShutdownHooks {
    state: std::sync::Arc<std::sync::Mutex<AutomaticShutdownState>>,
}
impl AutomaticShutdownHooks {
    pub(crate) fn register<F, Fut>(
        &self,
        signals: &[ShutdownSignal],
        close: F,
    ) -> Result<impl Future<Output = Result<(), String>> + Send + use<F, Fut>, String>
    where
        F: FnOnce(String) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| "shutdown signals require a Tokio runtime")?;
        let defaults;
        let signals = if signals.is_empty() {
            defaults = defaultShutdownSignals();
            &defaults[..]
        } else {
            signals
        };
        let (subscription, mut cancelled, mut outcome) = {
            let mut state = self.state.lock().unwrap();
            if *state.cancel.borrow() {
                return Err("application shutdown already started".into());
            }
            let mut new = Vec::new();
            for &signal in signals {
                if !state.registered.contains(&signal) && !new.contains(&signal) {
                    new.push(signal);
                }
            }
            let subscription = if new.is_empty() {
                None
            } else {
                Some(ShutdownSubscription::new(&new)?)
            };
            state.registered.extend(new);
            (
                subscription,
                state.cancel.subscribe(),
                state.outcome.subscribe(),
            )
        };
        if let Some(subscription) = subscription {
            let shared = self.state.clone();
            runtime.spawn(async move {
                let cancel_wait = async move {
                    while !*cancelled.borrow_and_update() {
                        if cancelled.changed().await.is_err() {
                            break;
                        }
                    }
                };
                let signal = tokio::select! {
                    biased;
                    _ = cancel_wait => return,
                    signal = subscription.wait() => signal,
                };
                {
                    let mut state = shared.lock().unwrap();
                    if *state.cancel.borrow() || state.triggered {
                        return;
                    }
                    state.triggered = true;
                    state.registered.clear();
                    state.cancel.send_replace(true);
                }
                let result = match signal {
                    Ok(signal) => crate::helpers::rethrow::invoke_callback(|| close(signal))
                        .await
                        .and_then(|v| v),
                    Err(error) => Err(error),
                };
                shared.lock().unwrap().outcome.send_replace(Some(result));
            });
        }
        Ok(async move {
            loop {
                if let Some(result) = outcome.borrow_and_update().clone() {
                    return result;
                }
                outcome
                    .changed()
                    .await
                    .map_err(|_| "shutdown hook task ended without an outcome".to_owned())?;
            }
        })
    }
    pub(crate) fn cancel(&self) {
        let mut state = self.state.lock().unwrap();
        state.registered.clear();
        state.cancel.send_replace(true);
        if !state.triggered && state.outcome.borrow().is_none() {
            state.outcome.send_replace(Some(Ok(())));
        }
    }
}

/// Automatic hooks run only for a subscribed OS signal, never on manual close.
pub(crate) fn terminate_after_shutdown(signal: &str, result: Result<(), String>) -> ! {
    if let Err(error) = result {
        eprintln!("Error during shutdown: {error}");
        std::process::exit(1);
    }
    #[cfg(unix)]
    restore_and_raise(signal);
    // Node on Windows exits with code 1 for kill(pid, SIGINT). SIGBREAK
    // follows the error exit path. Never broadcast to other console processes.
    #[cfg(windows)]
    if matches!(signal, "SIGINT" | "SIGBREAK") {
        std::process::exit(1);
    }
    std::process::exit(0)
}

#[cfg(unix)]
#[allow(unsafe_code)]
fn restore_and_raise(signal: &str) {
    let number = match signal {
        "SIGINT" => libc::SIGINT,
        "SIGTERM" => libc::SIGTERM,
        "SIGHUP" => libc::SIGHUP,
        "SIGQUIT" => libc::SIGQUIT,
        "SIGUSR1" => libc::SIGUSR1,
        "SIGUSR2" => libc::SIGUSR2,
        _ => return,
    };
    // SAFETY: only known catchable signals and the system default disposition
    // are used. Teardown has settled and this process is about to terminate.
    unsafe {
        if libc::signal(number, libc::SIG_DFL) != libc::SIG_ERR {
            libc::raise(number);
        }
    }
    std::process::exit(128 + number);
}
