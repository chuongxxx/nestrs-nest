use super::lazy_module_loader_options_interface::LazyModuleLoaderLoadOptions;
use crate::{
    injector::{
        container::NestContainer,
        injector::Injector,
        instance_loader::{InstanceLoader, block_on},
        module::Module,
        module_ref::ModuleRef,
    },
    interfaces::{
        module_definition_interface::ModuleDefinition, module_override_interface::ModuleOverride,
    },
    scanner::DependenciesScanner,
};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, Weak},

    thread,
};
// Per-poll native scope. No thread-local guard is held across a suspension,
// and InstanceLoader explicitly propagates it to its own provider jobs.
thread_local! { static BUILDING: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) }; }
pub(crate) fn is_building(container: &Arc<NestContainer>) -> bool {
    BUILDING.with(|s| s.borrow().contains(&(Arc::as_ptr(container) as usize)))
}
pub(crate) fn with_lazy_build_scope<T>(container: &Arc<NestContainer>, f: impl FnOnce() -> T) -> T {
    struct Exit;
    impl Drop for Exit {
        fn drop(&mut self) {
            BUILDING.with(|s| {
                s.borrow_mut().pop();
            });
        }
    }
    BUILDING.with(|s| s.borrow_mut().push(Arc::as_ptr(container) as usize));
    let _exit = Exit;
    f()
}
type LoadResult = Result<ModuleRef, String>;
type Waiter = tokio::sync::oneshot::Sender<LoadResult>;
pub(crate) type Flights = Mutex<HashMap<String, Vec<Waiter>>>;

// The build owns the registration even when the initiating caller is cancelled.
// Never wake a waiter while holding the map lock.
struct Flight {
    container: Arc<NestContainer>,
    token: String,
    result: Option<LoadResult>,
}
impl Drop for Flight {
    fn drop(&mut self) {
        let waiters = self.container.lazy_flights.lock().unwrap().remove(&self.token);
        let result = self.result.take().unwrap_or_else(|| Err("lazy module build aborted".into()));
        for waiter in waiters.into_iter().flatten() {
            let _ = waiter.send(result.clone());
        }
    }
}

#[derive(Clone)]
pub struct LazyModuleLoader {
    container: Weak<NestContainer>,
    workers: usize,
    gate: Arc<tokio::sync::Mutex<()>>,
    overrides: Arc<Vec<ModuleOverride>>,
}
impl LazyModuleLoader {
    pub fn new(container: &Arc<NestContainer>, workers: usize) -> Self {
        Self::with_overrides(container, workers, Vec::new())
    }
    pub(crate) fn with_overrides(
        container: &Arc<NestContainer>,
        workers: usize,
        overrides: Vec<ModuleOverride>,
    ) -> Self {
        Self {
            container: Arc::downgrade(container),
            workers: workers.max(1),
            gate: container.lazy_load_gate(),
            overrides: Arc::new(overrides),
        }
    }
    pub async fn load<F, Fut>(
        &self,
        loaderFn: F,
        options: LazyModuleLoaderLoadOptions,
    ) -> Result<ModuleRef, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<ModuleDefinition, String>>,
    {
        let container = self.container.upgrade().ok_or("container dropped")?;
        if is_building(&container) {
            return Err(
                "recursive lazy loading during the same container build is unsupported".into(),
            );
        }
        let definition = loaderFn().await?;
        // A lookup of an already published module needs no structural writer.
        // This also permits callers holding a read lease to reuse a ready module.
        let token = container
            .getModuleCompiler()
            .compile(&definition)
            .await?
            .token;
        if let Ok(_gate) = self.gate.try_lock()
            && let Ok(_graph) = container.tryGraphRead()
            && let Some(module) = container.getModuleByKey(&token)
            && module.is_bootstrap_ready()
        {
            return self.getTargetModuleRef(&module);
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let start = {
            let mut flights = container.lazy_flights.lock().unwrap();
            let waiting = flights.entry(token.clone()).or_default();
            waiting.push(tx);
            waiting.len() == 1
        };
        if start {
            let mut flight = Flight { container, token, result: None };
            let loader = self.clone();
            let build = async move {
                let _gate = loader.gate.lock().await;
                flight.result = Some(loader.buildModules(
                    &flight.container, &definition, &flight.token, options,
                ).await);
                drop(_gate);
                drop(flight);
            };
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(build);
            } else {
                thread::Builder::new().name("nest-lazy-load".into())
                    .spawn(move || block_on(build)).map_err(|e| e.to_string())?;
            }
        }
        rx.await.map_err(|_| "lazy module build cancelled".to_owned())?
    }
    async fn buildModules(
        &self,
        container: &Arc<NestContainer>,
        definition: &ModuleDefinition,
        token: &str,
        options: LazyModuleLoaderLoadOptions,
    ) -> Result<ModuleRef, String> {
        {
            let _graph = container.tryGraphRead()?;
            if let Some(module) = container.getModuleByKey(token)
                && module.is_bootstrap_ready()
            {
                return self.getTargetModuleRef(&module);
            }
        }
        let mut build = std::pin::pin!(
            container
                .graph_transaction(self.build_modules_inner(container, definition, token, options))
        );
        std::future::poll_fn(|cx| with_lazy_build_scope(container, || build.as_mut().poll(cx)))
            .await
    }
    async fn build_modules_inner(
        &self,
        container: &Arc<NestContainer>,
        definition: &ModuleDefinition,
        token: &str,
        options: LazyModuleLoaderLoadOptions,
    ) -> Result<ModuleRef, String> {
        // The module class instance and ModuleRef provider can exist before
        // the entire bootstrap has finished; use the all-phase ready marker.
        if let Some(module) = container.getModuleByKey(token)
            && module.is_bootstrap_ready()
        {
            return self.getTargetModuleRef(&module);
        }
        let scanner = DependenciesScanner::new(container.clone());
        let existing = container.getModules().values();
        let discovered = match scanner.scan_lazy_modules(definition, &self.overrides).await {
            Ok(modules) => modules,
            Err(error) => {
                Self::record_failure(container, &error);
                return Err(error);
            }
        };
        let target = discovered.first().cloned().ok_or("empty lazy module")?;
        let new = discovered
            .into_iter()
            .filter(|m| !m.is_bootstrap_ready())
            .collect::<Vec<_>>();
        // Only modules inserted by this invocation may be removed. A
        // preregistered but not-ready module belongs to its original owner.
        let inserted = new
            .iter()
            .filter(|m| !existing.iter().any(|old| Arc::ptr_eq(old, m)))
            .cloned()
            .collect::<Vec<_>>();
        // On registration failure restore old descriptors/imports before
        // deleting new modules. Commit only after construction succeeds.
        struct BuildRollback<'a> {
            scanner: &'a DependenciesScanner,
            modules: &'a [Arc<Module>],
            preregistered: &'a [Arc<Module>],
            construction_started: bool,
            committed: bool,
        }
        impl Drop for BuildRollback<'_> {
            fn drop(&mut self) {
                if !self.committed {
                    if self.construction_started {
                        for module in self.preregistered {
                            module.set_bootstrap_ready(false);
                            for (_, wrapper) in module
                                .providers()
                                .into_iter()
                                .chain(module.injectables())
                                .chain(module.controllers())
                                .chain(module.middlewares())
                            {
                                wrapper.invalidate_unready_instances();
                            }
                        }
                    }
                    self.scanner.removeModules(self.modules);
                }
            }
        }
        let preregistered = new
            .iter()
            .filter(|m| existing.iter().any(|old| Arc::ptr_eq(old, m)))
            .cloned()
            .collect::<Vec<_>>();
        let journals = preregistered
            .iter()
            .filter_map(|module| module.begin_scan())
            .collect::<Vec<_>>();
        let mut rollback = BuildRollback {
            scanner: &scanner,
            modules: &inserted,
            preregistered: &preregistered,
            construction_started: false,
            committed: false,
        };
        let mut dependency_cause = None;
        let result: Result<ModuleRef, String> = async {
            let module_map = self.createLazyModulesContainer(&new);
            let unscanned = new.iter().filter(|m| m.getProviderByKey(&crate::injector::instance_wrapper::InjectionToken::of::<ModuleRef>()).is_none()).cloned().collect::<Vec<_>>();
            scanner.scanModulesForDependencies(&unscanned, &self.overrides).await?;
            if scanner.hasApplicationProviders() {return Err("APP_* global enhancers are not supported in lazy-loaded modules; register them at bootstrap".into());}
            for module in &unscanned { module.addCoreProviders(container); }
            // A previous failed attempt may have removed newly added imports.
            // Refresh links without replacing already-registered descriptors.
            for module in &new {
                if !unscanned.iter().any(|m| Arc::ptr_eq(m, module)) {
                    scanner.reflectImports(module, &self.overrides).await?;
                }
                container.bindGlobalsToImports(module);
            }
            rollback.construction_started = true;
            let mut instanceLoader = InstanceLoader::new(
                container.clone(),
                Injector::new(container.clone()),
                self.workers,
            ).for_lazy_build();
            if !options.logger {
                instanceLoader.setLogger(None);
            }
            // Preserve scanning order; the map is for membership, not iteration order.
            instanceLoader
                .create_instances_detailed(Some(
                    new.iter()
                        .filter(|m| module_map.contains_key(&m.token()))
                        .cloned()
                        .collect(),
                ))
                .await.map_err(|error| {
                    dependency_cause = Some(error.graph_cause());
                    error.to_string()
                })?;
            self.getTargetModuleRef(&target)
        }
        .await;
        rollback.committed = result.is_ok();
        // Invalidate transient instances before restoring pre-build dependency edges.
        drop(rollback);
        if let Err(error) = &result {
            drop(journals);
            Self::record_failure_with_cause(container, error, dependency_cause);
        } else {
            for journal in journals {
                journal.commit();
            }
            if container.contextOptions().snapshot {
                crate::inspector::GraphInspector::new(container.clone()).inspectModules(None);
            }
        }
        result
    }
    fn record_failure(container: &Arc<NestContainer>, error: &str) {
        Self::record_failure_with_cause(container, error, None);
    }
    fn record_failure_with_cause(
        container: &Arc<NestContainer>,
        error: &str,
        cause: Option<
            crate::inspector::interfaces::serialized_graph_metadata_interface::GraphCause,
        >,
    ) {
        if container.contextOptions().snapshot {
            let inspector = crate::inspector::GraphInspector::new(container.clone());
            inspector.inspectModules(None);
            inspector.registerPartial(cause.unwrap_or_else(|| crate::inspector::interfaces::serialized_graph_metadata_interface::GraphCause::Unknown { error: error.to_owned() }));
        }
    }
    fn createLazyModulesContainer(&self, modules: &[Arc<Module>]) -> HashMap<String, Arc<Module>> {
        modules.iter().map(|m| (m.token(), m.clone())).collect()
    }
    fn getTargetModuleRef(&self, module: &Arc<Module>) -> Result<ModuleRef, String> {
        use crate::injector::instance_wrapper::InjectionToken;
        module.getProviderByKey(&InjectionToken::of::<ModuleRef>())
            .and_then(|wrapper| wrapper.instance())
            .and_then(|instance| instance.downcast::<ModuleRef>().ok())
            .map(|reference| (*reference).clone())
            .ok_or_else(|| format!("ModuleRef provider unavailable for {}", module.name()))
    }
}

#[cfg(test)]
#[test]
fn lazy_map_uses_compiled_token_and_retains_last_module() {
    let container = Arc::new(NestContainer::default());
    let loader = LazyModuleLoader::new(&container, 2);
    let a = Module::new::<u8>("Same");
    let b = Module::new::<u16>("Same");
    let c = Module::new::<u32>("Other");
    a.set_token("first");
    b.set_token("second");
    c.set_token("first");
    let map = loader.createLazyModulesContainer(&[a, b.clone(), c.clone()]);
    assert_eq!(map.len(), 2);
    assert!(Arc::ptr_eq(&map["first"], &c));
    assert!(Arc::ptr_eq(&map["second"], &b));
}
