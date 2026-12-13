pub mod utils {
    #[path = "get-instances-grouped-by-hierarchy-level.rs"]
    pub mod get_instances_grouped_by_hierarchy_level;
    #[path = "get-sorted-hierarchy-levels.rs"]
    pub mod get_sorted_hierarchy_levels;
}

use crate::injector::{
    constants::STATIC_CONTEXT,
    instance_wrapper::{Instance, InstanceWrapper},
    module::Module,
};
pub use nest_common::contracts::lifecycle::{HookCallback, HookFuture, NativeLifecycle};
use std::{
    collections::{BTreeMap, HashMap},
    future::poll_fn,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, Weak},
    task::Poll,
};
/// Return contract for convention-discovered Rust lifecycle methods.
pub trait IntoHookResult {
    fn into_hook_result(self) -> Result<(), String>;
}
impl IntoHookResult for () {
    fn into_hook_result(self) -> Result<(), String> {
        Ok(())
    }
}
impl IntoHookResult for Result<(), String> {
    fn into_hook_result(self) -> Result<(), String> {
        self
    }
}
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum HookPhase {
    Init,
    Destroy,
    Bootstrap,
    BeforeShutdown,
    Shutdown,
}
impl HookPhase {
    fn callback(self, h: &NativeLifecycle) -> Option<HookCallback> {
        match self {
            Self::Init => h.onModuleInit.clone(),
            Self::Destroy => h.onModuleDestroy.clone(),
            Self::Bootstrap => h.onApplicationBootstrap.clone(),
            Self::BeforeShutdown => h.beforeApplicationShutdown.clone(),
            Self::Shutdown => h.onApplicationShutdown.clone(),
        }
    }
    pub(crate) fn teardown(self) -> bool {
        matches!(self, Self::Destroy | Self::BeforeShutdown | Self::Shutdown)
    }
}
fn instances(wrapper: &InstanceWrapper) -> Vec<Instance> {
    if wrapper.isDetached() || !wrapper.isDependencyTreeStatic() || wrapper.isAlias() {
        return Vec::new();
    }
    let hosts = if wrapper.isTransient() {
        wrapper.getStaticTransientInstances()
    } else {
        vec![wrapper.getInstanceByContextId(&STATIC_CONTEXT, None)]
    };
    hosts
        .into_iter()
        .filter_map(|host| {
            let slot = host.lock().unwrap();
            // Prototype placeholders and partially constructed instances are not safe
            // lifecycle targets. Native useValue registrations are marked resolved.
            if slot.isResolved {
                slot.instance.clone()
            } else {
                None
            }
        })
        .collect()
}
fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).into()
    } else {
        "non-string panic payload".into()
    }
}
// Calling the callback and polling its future can each panic in Rust. Treat
// unwinding as a rejected hook; panic=abort cannot be recovered.
fn callOperator(callback: HookCallback, instance: Instance, signal: Option<String>) -> HookFuture {
    Box::pin(async move {
        let mut future =
            catch_unwind(AssertUnwindSafe(|| callback(instance, signal))).map_err(|payload| {
                format!("lifecycle callback panicked: {}", panic_message(payload))
            })?;
        poll_fn(
            |cx| match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
                Ok(result) => result,
                Err(payload) => Poll::Ready(Err(format!(
                    "lifecycle future panicked: {}",
                    panic_message(payload)
                ))),
            },
        )
        .await
    })
}
// Teardown progress belongs to one application lifecycle, not a global hook
// registry. A retry skips only completed callbacks for the exact same instance.
// Weak identities prevent retaining disposed resources solely for the ledger.
type HookKey = (HookPhase, String, usize);
type HookOutcome = (Weak<dyn std::any::Any + Send + Sync>, Result<(), String>);
#[derive(Default)]
pub(crate) struct HookProgress(Mutex<HashMap<HookKey, HookOutcome>>);
impl HookProgress {
    fn get(&self, key: &HookKey, instance: &Instance) -> Option<Result<(), String>> {
        self.0
            .lock()
            .unwrap()
            .get(key)
            .filter(|(weak, _)| {
                weak.upgrade()
                    .is_some_and(|old| Arc::ptr_eq(&old, instance))
            })
            .map(|(_, result)| result.clone())
    }
    fn record(&self, key: HookKey, instance: &Instance, result: &Result<(), String>) {
        self.0
            .lock()
            .unwrap()
            .insert(key, (Arc::downgrade(instance), result.clone()));
    }
    pub(crate) fn clear(&self, phase: HookPhase) {
        self.0.lock().unwrap().retain(|key, _| key.0 != phase);
    }
}
fn calls(
    wrapper: &InstanceWrapper,
    phase: HookPhase,
    signal: Option<String>,
    progress: Option<&Arc<HookProgress>>,
) -> Vec<HookFuture> {
    let Some(callback) = phase.callback(&wrapper.lifecycle()) else {
        return Vec::new();
    };
    instances(wrapper)
        .into_iter()
        .map(|instance| {
            let Some(progress) = progress else {
                return callOperator(callback.clone(), instance, signal.clone());
            };
            let progress = progress.clone();
            let callback = callback.clone();
            let signal = signal.clone();
            let key = (
                phase,
                wrapper.id().to_owned(),
                Arc::as_ptr(&instance) as *const () as usize,
            );
            Box::pin(async move {
                if let Some(result) = progress.get(&key, &instance) {
                    return result;
                }
                let result = callOperator(callback, instance.clone(), signal).await;
                progress.record(key, &instance, &result);
                result
            }) as HookFuture
        })
        .collect()
}
// Poll all hooks in a hierarchy level concurrently; no per-hook OS thread.
async fn join_level(futures: Vec<HookFuture>, settle_all: bool) -> Vec<Result<(), String>> {
    let mut pending = futures.into_iter().map(Some).collect::<Vec<_>>();
    let mut results = vec![None; pending.len()];
    let result = poll_fn(|cx| {
        let mut ready = true;
        for (i, future) in pending.iter_mut().enumerate() {
            if let Some(f) = future {
                match f.as_mut().poll(cx) {
                    Poll::Ready(result) => {
                        results[i] = Some(result);
                        *future = None;
                    }
                    Poll::Pending => ready = false,
                }
            }
        }
        // Start every peer, but do not wait for a blocked sibling after
        // init/bootstrap failed. Shutdown must still collect every error.
        if !settle_all {
            if let Some(error) = results.iter().flatten().find_map(|result| result.as_ref().err()) {
                return Poll::Ready(vec![Err(error.clone())]);
            }
        }
        if ready {
            Poll::Ready(results.iter_mut().map(|v| v.take().unwrap()).collect())
        } else {
            Poll::Pending
        }
    })
    .await;
    // Like Promise.all, rejecting one startup hook must not cancel peers
    // which already started. Never start the next hierarchy level on error.
    if !settle_all && pending.iter().any(Option::is_some) {
        let peers = async move {
            futures_util::future::join_all(pending.into_iter().flatten()).await;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(peers);
        } else {
            // A caller using a bare executor has no spawn handle. Only create
            // this shared worker on the exceptional path, never per hook.
            static WORKER: std::sync::OnceLock<std::io::Result<tokio::runtime::Runtime>> =
                std::sync::OnceLock::new();
            match WORKER.get_or_init(|| tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1).thread_name("nest-hooks").enable_all().build()) {
                Ok(runtime) => { runtime.spawn(peers); }
                Err(_) => peers.await,
            }
        }
    }
    result
}
pub(crate) async fn call_module(
    module: &Module,
    phase: HookPhase,
    signal: Option<String>,
) -> Result<(), String> {
    call_module_with_logger(module, phase, signal, &|message| eprintln!("{message}")).await
}
/// Hooks belonging to an application use that application's log sink, not a
/// process-global logger. The direct hook APIs retain a stderr fallback.
pub(crate) async fn call_module_with_logger(
    module: &Module,
    phase: HookPhase,
    signal: Option<String>,
    logger: &(dyn Fn(&str) + Send + Sync),
) -> Result<(), String> {
    let result = call_module_reporting(module, phase, signal, logger).await;
    // The direct hook functions retain upstream's allSettled/log semantics.
    if phase.teardown() { Ok(()) } else { result }
}
/// Application shutdown reports a failed teardown after all callbacks have run.
pub(crate) async fn call_module_reporting(
    module: &Module,
    phase: HookPhase,
    signal: Option<String>,
    logger: &(dyn Fn(&str) + Send + Sync),
) -> Result<(), String> {
    call_module_progress(module, phase, signal, logger, None).await
}
pub(crate) async fn call_module_progress(
    module: &Module,
    phase: HookPhase,
    signal: Option<String>,
    logger: &(dyn Fn(&str) + Send + Sync),
    progress: Option<&Arc<HookProgress>>,
) -> Result<(), String> {
    let mut groups: BTreeMap<usize, Vec<Arc<InstanceWrapper>>> = BTreeMap::new();
    let providers = module
        .getNonAliasProviders()
        .into_iter()
        .filter(|(token, _)| token != module.metatype());
    for (_, wrapper) in module
        .controllers()
        .into_iter()
        .chain(module.injectables())
        .chain(module.middlewares())
        .chain(providers)
    {
        groups
            .entry(wrapper.hierarchyLevel())
            .or_default()
            .push(wrapper);
    }
    let mut levels = groups.into_iter().collect::<Vec<_>>();
    if phase.teardown() {
        levels.reverse();
    }
    let mut first_error = None;
    for (_, wrappers) in levels {
        let futures = wrappers
            .iter()
            .flat_map(|w| calls(w, phase, signal.clone(), progress))
            .collect();
        for result in join_level(futures, phase.teardown()).await {
            if let Err(error) = result {
                if phase.teardown() {
                    logger(&format!("lifecycle teardown: {error}"));
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                } else {
                    return Err(error);
                }
            }
        }
    }
    if let Some(module_wrapper) = module.getProviderByKey(module.metatype()) {
        for result in join_level(calls(&module_wrapper, phase, signal, progress), phase.teardown()).await {
            if let Err(error) = result {
                if phase.teardown() {
                    logger(&format!("module teardown: {error}"));
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                } else {
                    return Err(error);
                }
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[path = "on-module-init.hook.rs"]
pub mod on_module_init_hook;

#[path = "on-module-destroy.hook.rs"]
pub mod on_module_destroy_hook;

#[path = "on-app-bootstrap.hook.rs"]
pub mod on_app_bootstrap_hook;

#[path = "before-app-shutdown.hook.rs"]
pub mod before_app_shutdown_hook;

#[path = "on-app-shutdown.hook.rs"]
pub mod on_app_shutdown_hook;

#[path = "shutdown-signals.rs"]
pub mod shutdown_signals;
