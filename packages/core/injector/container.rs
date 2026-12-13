use super::instance_wrapper::{
    ContextId, InjectionToken, Instance, InstancePerContext, InstanceWrapper, ProviderOverride,
};
use super::opaque_key_factory::{
    by_reference_module_opaque_key_factory::{
        ByReferenceModuleOpaqueKeyFactory, KeyGenerationStrategy,
    },
    deep_hashed_module_opaque_key_factory::DeepHashedModuleOpaqueKeyFactory,
    interfaces::module_opaque_key_factory_interface::ModuleOpaqueKeyFactory,
};
use super::{
    compiler::{ModuleCompiler, ModuleFactory},
    internal_providers_storage::InternalProvidersStorage,
    module::{HostCollection, Module},
    modules_container::ModulesContainer,
};
use crate::application_config::ApplicationConfig;
use crate::helpers::http_adapter_host::HttpAdapterHost;
use crate::inspector::initialize_on_preview_allowlist::InitializeOnPreviewAllowlist;
use crate::interfaces::module_definition_interface::{
    ModuleDefinition, ModuleMetadata, NativeProvider,
};
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Condvar, Mutex, RwLock},
};

/// The callback may return an instrumented instance of the same concrete Rust type.
/// Errors, panics and incompatible types fall back to the original instance.
pub type InstanceDecorator = Arc<dyn Fn(Instance) -> Result<Instance, String> + Send + Sync>;
/// A fully initialized shell can be shared before its dependencies resolve.
/// The finalizer transfers constructor state into that exact allocation.
#[derive(Clone)]
pub struct PrototypePlan {
    pub(crate) allocate: Arc<dyn Fn() -> Instance + Send + Sync>,
    pub(crate) initialize: Arc<dyn Fn(&Instance, &Instance) -> Result<(), String> + Send + Sync>,
}
#[derive(Clone, Default)]
pub struct ContextOptions {
    pub preview: bool,
    pub snapshot: bool,
    pub deepHash: bool,
    pub instanceDecorator: Option<InstanceDecorator>,
    pub prototypes: HashMap<std::any::TypeId, PrototypePlan>,
    pub logger: crate::nest_application_context::LoggerOptions,
}
impl ContextOptions {
    pub fn withPrototype<T: Send + Sync + 'static>(
        mut self,
        allocate: impl Fn() -> T + Send + Sync + 'static,
        initialize: impl Fn(&T, &T) -> Result<(), String> + Send + Sync + 'static,
    ) -> Self {
        self.prototypes.insert(std::any::TypeId::of::<T>(), PrototypePlan {
            allocate: Arc::new(move || Arc::new(allocate())),
            initialize: Arc::new(move |shell, constructed| {
                let shell = shell.downcast_ref::<T>().ok_or("prototype type mismatch")?;
                let value = constructed.downcast_ref::<T>().ok_or("constructor type mismatch")?;
                initialize(shell, value)
            }),
        });
        self
    }
    /// Wrap any implementation of a shared interface, including Arc<dyn Trait>
    /// stored as an Instance. Other providers pass through unchanged.
    pub fn withContractDecorator<T: ?Sized + Send + Sync + 'static>(
        mut self,
        decorate: impl Fn(Arc<T>) -> Result<Arc<T>, String> + Send + Sync + 'static,
    ) -> Self {
        let previous = self.instanceDecorator.take();
        self.instanceDecorator = Some(Arc::new(move |value| {
            let value = match &previous {
                Some(previous) => previous(value)?,
                None => value,
            };
            let Some(contract) = value.downcast_ref::<Arc<T>>() else { return Ok(value) };
            Ok(Arc::new(decorate(contract.clone())?) as Instance)
        }));
        self
    }
    pub fn withInstanceDecorator(mut self, decorator: InstanceDecorator) -> Self {
        self.instanceDecorator = Some(decorator);
        self
    }
}
pub struct AddModuleResult {
    pub moduleRef: Arc<Module>,
    pub inserted: bool,
}
/// Rust equivalent of the keyed DynamicModule metadata overload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DynamicMetadataKey {
    Imports,
    Providers,
    Controllers,
    Exports,
}
#[derive(Clone)]
pub enum DynamicMetadataEntries {
    Imports(Vec<ModuleDefinition>),
    Providers(Vec<NativeProvider>),
    Controllers(Vec<NativeProvider>),
    Exports(Vec<InjectionToken>),
}

// The scanner/lazy builder owns a structural writer transaction. Regular
// container operations serialize synchronous edits and use poll-scoped
// transactions for async compilation, without an OS mutex across an await.
#[derive(Default)]
pub(crate) struct GraphWriteState {
    transaction: bool,
    writers: usize,
    readers: usize,
    writer_thread: Option<std::thread::ThreadId>,
    writer_ready: Arc<Condvar>,
}

/// A structural graph read lease. Holding this lease prevents new scanner,
/// lazy-load and official container mutations from starting. It does not lock
/// instance data. Managed Module/ModulesContainer edits use the same gate.
/// Drop before attempting a graph mutation. No OS lock is held across await.
#[must_use = "hold the read lease for the entire graph-dependent operation"]
pub struct GraphReadGuard {
    state: Arc<Mutex<GraphWriteState>>,
}
impl Drop for GraphReadGuard {
    fn drop(&mut self) {
        self.state.lock().unwrap().readers -= 1;
    }
}
thread_local! {
    static GRAPH_INTERNAL_READ_SCOPE: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
}
fn internal_graph_read(key: usize) -> bool {
    in_graph_transaction(key) || GRAPH_INTERNAL_READ_SCOPE.with(|s| s.borrow().contains(&key))
}
impl GraphReadGuard {
    pub(crate) fn acquire(state: &Arc<Mutex<GraphWriteState>>) -> Result<Self, String> {
        let key = Arc::as_ptr(state) as usize;
        let mut access = state.lock().unwrap();
        let internal = access.transaction && internal_graph_read(key);
        if !internal && (access.transaction || access.writers != 0) {
            return Err("container graph is being modified; retry after publication".into());
        }
        access.readers = access
            .readers
            .checked_add(1)
            .ok_or("too many graph readers")?;
        Ok(Self {
            state: state.clone(),
        })
    }
}
thread_local! {
    static GRAPH_TRANSACTION_SCOPE: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
}
fn in_graph_transaction(key: usize) -> bool {
    GRAPH_TRANSACTION_SCOPE.with(|scope| scope.borrow().contains(&key))
        && !GRAPH_INTERNAL_READ_SCOPE.with(|scope| scope.borrow().contains(&key))
}
fn in_graph_scope<T>(key: usize, operation: impl FnOnce() -> T) -> T {
    struct Exit;
    impl Drop for Exit {
        fn drop(&mut self) {
            GRAPH_TRANSACTION_SCOPE.with(|scope| {
                scope.borrow_mut().pop();
            });
        }
    }
    GRAPH_TRANSACTION_SCOPE.with(|scope| scope.borrow_mut().push(key));
    let _exit = Exit;
    operation()
}
// Synchronous configuration calls can nest (container -> module -> wrapper).
// Serialize peer writers, but do not block on a foreign graph while already
// inside another configuration callback. Async callers use graph_transaction.
thread_local! {
    static GRAPH_SYNC_WRITE_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
pub(crate) struct GraphWriteLease {
    state: Arc<Mutex<GraphWriteState>>,
    // A thread-owned lease must never migrate to another executor worker.
    _local: std::marker::PhantomData<std::rc::Rc<()>>,
}
impl GraphWriteLease {
    pub(crate) fn acquire(state: &Arc<Mutex<GraphWriteState>>) -> Result<Self, String> {
        let key = Arc::as_ptr(state) as usize;
        let thread = std::thread::current().id();
        let mut access = state.lock().unwrap();
        loop {
            let transaction_owner = access.transaction && in_graph_transaction(key);
            if access.transaction && !transaction_owner {
                return Err(
                    "container graph has an active transaction; retry mutation after publication"
                        .into(),
                );
            }
            if !transaction_owner && access.readers != 0 {
                return Err(
                    "container graph has active readers; retry mutation after publication".into(),
                );
            }
            if access
                .writer_thread
                .as_ref()
                .is_none_or(|owner| *owner == thread)
            {
                break;
            }
            if GRAPH_SYNC_WRITE_DEPTH.with(|depth| depth.get() != 0)
                || GRAPH_TRANSACTION_SCOPE.with(|scope| !scope.borrow().is_empty())
                || GRAPH_INTERNAL_READ_SCOPE.with(|scope| !scope.borrow().is_empty())
            {
                return Err("nested graph mutation conflicts with another writer".into());
            }
            let ready = access.writer_ready.clone();
            access = ready.wait(access).unwrap();
        }
        access.writers = access
            .writers
            .checked_add(1)
            .ok_or("too many graph writers")?;
        access.writer_thread = Some(thread);
        GRAPH_SYNC_WRITE_DEPTH.with(|depth| depth.set(depth.get() + 1));
        Ok(Self {
            state: state.clone(),
            _local: std::marker::PhantomData,
        })
    }
}
impl Drop for GraphWriteLease {
    fn drop(&mut self) {
        let mut access = self.state.lock().unwrap();
        access.writers -= 1;
        if access.writers == 0 {
            access.writer_thread = None;
            access.writer_ready.notify_all();
        }
        GRAPH_SYNC_WRITE_DEPTH.with(|depth| depth.set(depth.get() - 1));
    }
}
struct GraphTransactionLease<'a> {
    state: &'a Mutex<GraphWriteState>,
}
impl Drop for GraphTransactionLease<'_> {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        state.transaction = false;
        state.writer_ready.notify_all();
    }
}
struct ScopedGraphFuture<F> {
    key: usize,
    future: Option<Pin<Box<F>>>,
}
impl<F: Future> Future for ScopedGraphFuture<F> {
    type Output = F::Output;
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        in_graph_scope(this.key, || {
            this.future
                .as_mut()
                .expect("graph future present")
                .as_mut()
                .poll(cx)
        })
    }
}
impl<F> Drop for ScopedGraphFuture<F> {
    fn drop(&mut self) {
        // On cancellation the journal's Drop must execute with the same writer
        // authorization, before releasing the transaction lease.
        in_graph_scope(self.key, || drop(self.future.take()));
    }
}

// A savepoint for native atomic configuration calls. Scanner/lazy loader keep
// their own construction journals; tracked registration APIs retain all-settled
// semantics. Runtime instances and external callback side effects are not transactional.
struct ConfigurationSavepoint<'a> {
    container: &'a NestContainer,
    entries: Vec<(String, Arc<Module>)>,
    metadata: HashMap<String, Arc<ModuleMetadata>>,
    dynamic: HashMap<String, Arc<ModuleMetadata>>,
    globals: Vec<Arc<Module>>,
    core: Option<Arc<Module>>,
    owners: HashMap<String, std::sync::Weak<Module>>,
    journals: Vec<super::module::ModuleScanTransaction>,
    committed: bool,
}
impl ConfigurationSavepoint<'_> {
    fn commit(mut self) -> Self {
        self.committed = true;
        for journal in self.journals.drain(..) {
            journal.commit();
        }
        let c = self.container;
        let retired = c
            .configuration_retired
            .lock()
            .unwrap()
            .take()
            .unwrap_or_default();
        let live = c.modules.values();
        for module in retired {
            if !live.iter().any(|m| Arc::ptr_eq(m, &module)) {
                module.detach_all();
            }
        }
        self
    }
}
impl Drop for ConfigurationSavepoint<'_> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let c = self.container;
        let retired = c
            .configuration_retired
            .lock()
            .unwrap()
            .take()
            .unwrap_or_default();
        let current = c.modules.entries();
        c.modules.restore_entries(std::mem::take(&mut self.entries));
        let old_metadata = std::mem::replace(
            &mut *c.metadata.write().unwrap(),
            std::mem::take(&mut self.metadata),
        );
        let old_dynamic = std::mem::replace(
            &mut *c.dynamicModulesMetadata.write().unwrap(),
            std::mem::take(&mut self.dynamic),
        );
        let old_globals = std::mem::replace(
            &mut *c.globalModules.write().unwrap(),
            std::mem::take(&mut self.globals),
        );
        let old_core = std::mem::replace(
            &mut *c.internalCoreModule.write().unwrap(),
            self.core.take(),
        );
        *c.metadata_owners.write().unwrap() = std::mem::take(&mut self.owners);
        self.journals.clear();
        for module in current.into_iter().map(|(_, m)| m).chain(retired) {
            if !c.modules.values().iter().any(|m| Arc::ptr_eq(m, &module)) {
                module.detach_all();
            }
        }
        drop((old_metadata, old_dynamic, old_globals, old_core));
    }
}

pub struct NestContainer {
    pub(crate) warnedMiddlewareFilters: std::sync::Mutex<std::collections::HashSet<std::any::TypeId>>,
    modules: Arc<ModulesContainer>,
    serializedGraph: Arc<crate::inspector::SerializedGraph>,
    globalModules: RwLock<Vec<Arc<Module>>>,
    metadata: RwLock<HashMap<String, Arc<ModuleMetadata>>>,
    dynamicModulesMetadata: RwLock<HashMap<String, Arc<ModuleMetadata>>>,
    internalProvidersStorage: InternalProvidersStorage,
    applicationConfig: Arc<ApplicationConfig>,
    contextOptions: ContextOptions,
    logger: crate::nest_application_context::ApplicationLogger,
    moduleCompiler: Arc<ModuleCompiler>,
    internalCoreModule: Arc<RwLock<Option<Arc<Module>>>>,
    // Protect publication/removal; no user code or await while held.
    mutation: Mutex<()>,
    metadata_owners: RwLock<HashMap<String, std::sync::Weak<Module>>>,
    configuration_retired: Mutex<Option<Vec<Arc<Module>>>>,
    // Serialize ordinary async registration calls; scanner transactions keep
    // their existing fail-fast admission. Nested registration reuses its owner.
    configuration_gate: tokio::sync::Mutex<()>,
    // All LazyModuleLoader handles for this container share the same publication gate.
    lazy_load_gate: Arc<tokio::sync::Mutex<()>>,
    pub(crate) lazy_flights: super::lazy_module_loader::lazy_module_loader::Flights,
}
impl Default for NestContainer {
    fn default() -> Self {
        Self::new(None, ContextOptions::default())
    }
}
impl NestContainer {
    pub fn new(config: Option<Arc<ApplicationConfig>>, options: ContextOptions) -> Self {
        let factory: Arc<dyn ModuleOpaqueKeyFactory> = if options.deepHash {
            Arc::new(DeepHashedModuleOpaqueKeyFactory::new())
        } else {
            Arc::new(ByReferenceModuleOpaqueKeyFactory::new(
                if options.snapshot {
                    KeyGenerationStrategy::Shallow
                } else {
                    KeyGenerationStrategy::Random
                },
            ))
        };
        let modules = Arc::new(ModulesContainer::new());
        Self {
            internalCoreModule: modules.internal_core.clone(),
            modules,
            serializedGraph: Arc::new(crate::inspector::SerializedGraph::new()),
            globalModules: RwLock::new(Vec::new()),
            metadata: RwLock::new(HashMap::new()),
            dynamicModulesMetadata: RwLock::new(HashMap::new()),
            internalProvidersStorage: InternalProvidersStorage::new(),
            applicationConfig: config.unwrap_or_default(),
            warnedMiddlewareFilters: Default::default(),
            logger: crate::nest_application_context::ApplicationLogger::new(&options.logger),
            contextOptions: options,
            moduleCompiler: Arc::new(ModuleCompiler::new(factory)),
            mutation: Mutex::new(()),
            metadata_owners: RwLock::new(HashMap::new()),
            configuration_retired: Mutex::new(None),
            configuration_gate: tokio::sync::Mutex::new(()),
            lazy_load_gate: Arc::new(tokio::sync::Mutex::new(())),
            lazy_flights: Default::default(),
        }
    }
    fn graph_key(&self) -> usize {
        Arc::as_ptr(&self.modules.graph_state) as usize
    }
    pub(crate) fn owns_graph_transaction(&self) -> bool {
        in_graph_transaction(self.graph_key())
    }
    pub(crate) fn canDetachGraphRead(&self) -> bool {
        !internal_graph_read(self.graph_key())
    }
    fn graph_write_lease(&self) -> Result<GraphWriteLease, String> {
        GraphWriteLease::acquire(&self.modules.graph_state)
    }
    pub(crate) async fn graph_transaction<T>(
        &self,
        operation: impl Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        let key = self.graph_key();
        if in_graph_transaction(key) {
            return operation.await;
        }
        let _lease = {
            let mut state = self.modules.graph_state.lock().unwrap();
            if state.transaction || state.writers != 0 || state.readers != 0 {
                return Err("container graph has conflicting structural readers or writers".into());
            }
            state.transaction = true;
            GraphTransactionLease {
                state: &self.modules.graph_state,
            }
        };
        ScopedGraphFuture {
            key,
            future: Some(Box::pin(operation)),
        }
        .await
    }

    async fn graph_configuration_transaction<T>(
        &self,
        operation: impl Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        let key = self.graph_key();
        if in_graph_transaction(key) {
            return operation.await;
        }
        // A construction worker may read the staging graph but cannot queue
        // a mutation behind the very transaction waiting for that worker.
        if GRAPH_INTERNAL_READ_SCOPE.with(|scope| scope.borrow().contains(&key)) {
            return Err("graph construction worker cannot start a structural edit".into());
        }
        let nested = GRAPH_SYNC_WRITE_DEPTH.with(|depth| depth.get() != 0)
            || GRAPH_TRANSACTION_SCOPE.with(|scope| !scope.borrow().is_empty())
            || GRAPH_INTERNAL_READ_SCOPE.with(|scope| !scope.borrow().is_empty());
        let _gate = if nested {
            self.configuration_gate
                .try_lock()
                .map_err(|_| "nested configuration conflicts with another graph writer")?
        } else {
            self.configuration_gate.lock().await
        };
        self.graph_transaction(operation).await
    }

    pub(crate) async fn atomic_configuration<T>(
        &self,
        operation: impl Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        // An enclosing scanner transaction already owns its own journal.
        if self.owns_graph_transaction() {
            return operation.await;
        }
        let (value, committed) = self
            .graph_configuration_transaction(async {
                let entries = self.modules.entries();
                let mut journals = Vec::with_capacity(entries.len());
                for (_, module) in &entries {
                    journals.push(
                        module
                            .begin_scan()
                            .ok_or("module already has a configuration journal")?,
                    );
                }
                let savepoint = ConfigurationSavepoint {
                    container: self,
                    entries,
                    metadata: self.metadata.read().unwrap().clone(),
                    dynamic: self.dynamicModulesMetadata.read().unwrap().clone(),
                    globals: self.globalModules.read().unwrap().clone(),
                    core: self.internalCoreModule.read().unwrap().clone(),
                    owners: self.metadata_owners.read().unwrap().clone(),
                    journals,
                    committed: false,
                };
                *self.configuration_retired.lock().unwrap() = Some(Vec::new());
                let value = operation.await?;
                Ok((value, savepoint.commit()))
            })
            .await?;
        // Snapshot descriptors may own application values with reentrant destructors.
        drop(committed);
        Ok(value)
    }
    fn retire_module(&self, module: Arc<Module>) {
        let mut pending = self.configuration_retired.lock().unwrap();
        if let Some(list) = pending.as_mut() {
            list.push(module);
            return;
        }
        drop(pending);
        module.detach_all();
    }
    fn metadata_owner_is_current(&self, token: &str) -> bool {
        let owners = self.metadata_owners.read().unwrap();
        match owners.get(token) {
            None => true, // explicitly registered, unattached dynamic metadata
            Some(owner) => owner.upgrade().is_some_and(|owner| {
                self.modules
                    .get(token)
                    .is_some_and(|current| Arc::ptr_eq(&owner, &current))
            }),
        }
    }
    /// Reconcile stale token-indexed metadata after direct registry edits.
    /// Unattached dynamic metadata is intentionally supported by the low-level API.
    pub fn reconcileMetadataIndexes(&self) -> Result<usize, String> {
        let _writer = self.graph_write_lease()?;
        let keys = self
            .metadata_owners
            .read()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        let stale = keys
            .into_iter()
            .filter(|key| !self.metadata_owner_is_current(key))
            .collect::<Vec<_>>();
        let live = self.modules.values();
        let mut retired = Vec::new();
        let mut stale_modules = Vec::new();
        for key in &stale {
            if let Some(module) = self
                .metadata_owners
                .write()
                .unwrap()
                .remove(key)
                .and_then(|owner| owner.upgrade())
                && !live.iter().any(|m| Arc::ptr_eq(m, &module))
            {
                stale_modules.push(module);
            }
            retired.extend(self.metadata.write().unwrap().remove(key));
            retired.extend(self.dynamicModulesMetadata.write().unwrap().remove(key));
        }
        if !stale_modules.is_empty() {
            let stale_identity =
                |module: &Arc<Module>| stale_modules.iter().any(|old| Arc::ptr_eq(old, module));
            self.globalModules
                .write()
                .unwrap()
                .retain(|m| !stale_identity(m));
            let mut core = self.internalCoreModule.write().unwrap();
            if core.as_ref().is_some_and(stale_identity) {
                *core = None;
            }
            drop(core);
            for module in &live {
                for old in &stale_modules {
                    module.removeImport(old);
                }
            }
            // A direct registry removal is not a request to destroy external
            // handles. Container-owned retirement is handled by removeModules.
        }
        drop(retired);
        Ok(stale.len())
    }

    /// Fail-fast admission, not an async wait: constructors or hooks which
    /// attempt a structural change while resolving a graph must not deadlock.
    pub fn tryGraphRead(&self) -> Result<GraphReadGuard, String> {
        self.modules.tryGraphRead()
    }
    /// Guard native resolution against using a module owned by a different
    /// application. Standalone descriptors remain available to native tools.
    pub fn tryGraphReadForModule(&self, module: &Module) -> Result<GraphReadGuard, String> {
        let guard = self.tryGraphRead()?;
        if !module.belongs_to_graph(&self.modules.graph_state) {
            return Err("module belongs to another live container graph".into());
        }
        Ok(guard)
    }
    /// InstanceLoader's own jobs can see the transaction's staging graph, but
    /// must not be able to obtain structural write authorization.
    pub(crate) fn with_graph_internal_read<T>(&self, f: impl FnOnce() -> T) -> T {
        struct Exit;
        impl Drop for Exit {
            fn drop(&mut self) {
                GRAPH_INTERNAL_READ_SCOPE.with(|scope| {
                    scope.borrow_mut().pop();
                });
            }
        }
        GRAPH_INTERNAL_READ_SCOPE.with(|scope| scope.borrow_mut().push(self.graph_key()));
        let _exit = Exit;
        f()
    }
    pub(crate) fn lazy_load_gate(&self) -> Arc<tokio::sync::Mutex<()>> {
        self.lazy_load_gate.clone()
    }
    pub fn applicationConfig(&self) -> Arc<ApplicationConfig> {
        self.applicationConfig.clone()
    }
    pub(crate) fn logger(&self) -> &crate::nest_application_context::ApplicationLogger {
        &self.logger
    }
    pub fn contextOptions(&self) -> &ContextOptions {
        &self.contextOptions
    }
    pub fn setHttpAdapter(&self, adapter: Instance) {
        self.internalProvidersStorage.set_httpAdapter(adapter);
    }
    pub fn getHttpAdapterRef(&self) -> Option<Instance> {
        self.internalProvidersStorage.httpAdapter()
    }
    pub fn getHttpAdapterHostRef(&self) -> Arc<HttpAdapterHost> {
        self.internalProvidersStorage.httpAdapterHost()
    }
    pub fn serializedGraph(&self) -> Arc<crate::inspector::SerializedGraph> {
        self.serializedGraph.clone()
    }
    pub fn getModules(&self) -> Arc<ModulesContainer> {
        self.modules.clone()
    }
    pub fn getModuleCompiler(&self) -> Arc<ModuleCompiler> {
        self.moduleCompiler.clone()
    }
    pub fn getModuleByKey(&self, token: &str) -> Option<Arc<Module>> {
        self.modules.get(token)
    }
    /// Checked graph lookup; a busy graph is not an absent module.
    pub fn tryGetModuleByKey(&self, token: &str) -> Result<Option<Arc<Module>>, String> {
        self.modules.tryGet(token)
    }
    pub fn tryMetadata(&self, token: &str) -> Result<Option<Arc<ModuleMetadata>>, String> {
        let _graph = self.tryGraphRead()?;
        Ok(self.metadata(token))
    }
    pub fn tryGetDynamicMetadataByToken(
        &self,
        token: &str,
    ) -> Result<Option<Arc<ModuleMetadata>>, String> {
        let _graph = self.tryGraphRead()?;
        Ok(self.getDynamicMetadataByToken(token))
    }
    pub fn getInternalCoreModuleRef(&self) -> Option<Arc<Module>> {
        let core = self.internalCoreModule.read().unwrap().clone()?;
        let token = core.token();
        let was_registered = self
            .metadata_owners
            .read()
            .unwrap()
            .get(&token)
            .and_then(|owner| owner.upgrade())
            .is_some_and(|owner| Arc::ptr_eq(&owner, &core));
        if was_registered && !self.metadata_owner_is_current(&token) {
            return None;
        }
        Some(core)
    }
    pub fn getModuleTokenFactory(&self) -> Arc<dyn ModuleOpaqueKeyFactory> {
        self.moduleCompiler.moduleOpaqueKeyFactory()
    }
    pub fn metadata(&self, token: &str) -> Option<Arc<ModuleMetadata>> {
        if !self.metadata_owner_is_current(token) {
            return None;
        }
        self.metadata.read().unwrap().get(token).cloned()
    }
    pub fn getDynamicMetadataByToken(&self, token: &str) -> Option<Arc<ModuleMetadata>> {
        if !self.metadata_owner_is_current(token) {
            return None;
        }
        self.dynamicModulesMetadata
            .read()
            .unwrap()
            .get(token)
            .cloned()
    }
    pub fn get_dynamic_metadata_by_key(
        &self,
        token: &str,
        key: DynamicMetadataKey,
    ) -> DynamicMetadataEntries {
        let metadata = self.getDynamicMetadataByToken(token);
        match key {
            DynamicMetadataKey::Imports => DynamicMetadataEntries::Imports(
                metadata.map_or_else(Vec::new, |m| m.imports.clone()),
            ),
            DynamicMetadataKey::Providers => DynamicMetadataEntries::Providers(
                metadata.map_or_else(Vec::new, |m| m.providers.clone()),
            ),
            DynamicMetadataKey::Controllers => DynamicMetadataEntries::Controllers(
                metadata.map_or_else(Vec::new, |m| m.controllers.clone()),
            ),
            DynamicMetadataKey::Exports => DynamicMetadataEntries::Exports(
                metadata.map_or_else(Vec::new, |m| m.exports.clone()),
            ),
        }
    }
    async fn compile_module(
        &self,
        definition: Option<&ModuleDefinition>,
        scope: &[String],
    ) -> Result<ModuleFactory, String> {
        use crate::errors::exceptions::undefined_forwardref_exception::UndefinedForwardRefException;
        let undefined = || {
            UndefinedForwardRefException::new(&scope.iter().map(String::as_str).collect::<Vec<_>>())
                .to_string()
        };
        let definition = definition.ok_or_else(undefined)?;
        // Resolve an empty forward reference without caching the absence.
        // Arbitrary resolver errors still propagate unmodified.
        let resolved;
        let definition = if let ModuleDefinition::Forward(reference) = definition {
            reference.await_import().await?;
            resolved = self
                .moduleCompiler
                .try_resolve_forward_reference(reference)?
                .ok_or_else(undefined)?;
            &resolved
        } else {
            definition
        };
        self.moduleCompiler.compile(definition).await
    }
    pub fn addModule<'a>(
        &'a self,
        definition: impl Into<Option<&'a ModuleDefinition>> + Send + 'a,
    ) -> Pin<Box<dyn Future<Output = Result<AddModuleResult, String>> + Send + 'a>> {
        Box::pin(async move {
            self.atomic_configuration(async {
                self.add_module_tracked(definition.into(), &[], &mut Vec::new())
                    .await
            })
            .await
        })
    }
    /// Public registration mirrors upstream dynamic-import expansion. The caller
    /// may keep the inserted list even on error, for explicit rollback.
    pub fn add_module_tracked<'a>(
        &'a self,
        definition: Option<&'a ModuleDefinition>,
        scope: &'a [String],
        inserted: &'a mut Vec<Arc<Module>>,
    ) -> Pin<Box<dyn Future<Output = Result<AddModuleResult, String>> + Send + 'a>> {
        Box::pin(self.graph_configuration_transaction(async move {
            let factory = self.compile_module(definition, scope).await?;
            let dynamic = factory.dynamicMetadata.clone();
            let result = self.setModule(factory, false, true);
            if result.inserted {
                inserted.push(result.moduleRef.clone());
                let mut child_scope = scope.to_vec();
                child_scope.push(result.moduleRef.name().to_owned());
                self.register_dynamic_imports(dynamic.as_deref(), &child_scope, inserted)
                    .await?;
                if result.moduleRef.isGlobal() { self.try_add_global_module(result.moduleRef.clone())?; }
            }
            Ok(result)
        }))
    }
    /// Scanner owns a DFS with override handling and rollback, so it registers one
    /// node at a time rather than implicitly adding untracked dynamic children.
    pub(crate) async fn register_module_only(
        &self,
        definition: &ModuleDefinition,
    ) -> Result<AddModuleResult, String> {
        self.graph_configuration_transaction(async {
            Ok(self.setModule(self.compile_module(Some(definition), &[]).await?, false, false))
        })
        .await
    }
    pub async fn add_module_async(
        &self,
        definition: impl Future<Output = Result<ModuleDefinition, String>> + Send,
    ) -> Result<AddModuleResult, String> {
        let definition = definition.await?;
        self.addModule(&definition).await
    }
    pub async fn replaceModule<'a>(
        &self,
        old: impl Into<Option<&'a ModuleDefinition>>,
        new: impl Into<Option<&'a ModuleDefinition>>,
    ) -> Result<AddModuleResult, String> {
        let old = old.into();
        let new = new.into();
        self.atomic_configuration(async {
            self.replace_module_tracked(old, new, &[], &mut Vec::new())
                .await
        })
        .await
    }
    pub async fn replace_module_tracked(
        &self,
        old: Option<&ModuleDefinition>,
        new: Option<&ModuleDefinition>,
        scope: &[String],
        inserted: &mut Vec<Arc<Module>>,
    ) -> Result<AddModuleResult, String> {
        self.graph_configuration_transaction(async {
            let old = self.compile_module(old, scope).await?;
            let mut factory = self.compile_module(new, scope).await?;
            factory.token = old.token;
            let dynamic = factory.dynamicMetadata.clone();
            let result = self.setModule(factory, true, true);
            inserted.push(result.moduleRef.clone());
            let mut child_scope = scope.to_vec();
            child_scope.push(result.moduleRef.name().to_owned());
            self.register_dynamic_imports(dynamic.as_deref(), &child_scope, inserted)
                .await?;
            if result.moduleRef.isGlobal() { self.try_add_global_module(result.moduleRef.clone())?; }
            Ok(result)
        })
        .await
    }
    pub(crate) async fn replace_module_only(
        &self,
        old: &ModuleDefinition,
        new: &ModuleDefinition,
    ) -> Result<AddModuleResult, String> {
        self.graph_configuration_transaction(async {
            let token = self.compile_module(Some(old), &[]).await?.token;
            let mut factory = self.compile_module(Some(new), &[]).await?;
            factory.token = token;
            Ok(self.setModule(factory, true, false))
        })
        .await
    }
    fn setModule(&self, factory: ModuleFactory, replace: bool, defer_global: bool) -> AddModuleResult {
        self.reconcileMetadataIndexes()
            .expect("registration owns graph writer");
        let _lock = self.mutation.lock().unwrap();
        if !replace && let Some(moduleRef) = self.modules.get(&factory.token) {
            return AddModuleResult {
                moduleRef,
                inserted: false,
            };
        }
        // Replacement is serialized with additions/removals, and the ordered
        // registry keeps the original key position. Do not delete/reinsert it.
        let previous = replace.then(|| self.modules.get(&factory.token)).flatten();
        let native = &factory.metadata.module;
        let moduleRef = Module::from_registration_with_decorator(
            native.registration.clone(),
            self.contextOptions.instanceDecorator.clone(),
        );
        moduleRef.set_token(&factory.token);
        moduleRef.set_initOnPreview(self.shouldInitOnPreview(moduleRef.metatype()));
        let module_wrapper = moduleRef.getProviderByKey(moduleRef.metatype()).unwrap();
        if let Some(constructor) = &native.constructor {
            module_wrapper.set_native_constructor(constructor.clone());
        }
        module_wrapper.set_lifecycle(native.lifecycle.clone());
        module_wrapper.set_native_metadata(native.metadata.clone());
        let old_metadata = self
            .metadata
            .write()
            .unwrap()
            .insert(factory.token.clone(), factory.metadata.clone());
        let mut old_dynamic = Vec::new();
        if let Some(previous) = &previous {
            old_dynamic.extend(
                self.dynamicModulesMetadata
                    .write()
                    .unwrap()
                    .remove(&factory.token),
            );
            self.globalModules
                .write()
                .unwrap()
                .retain(|m| !Arc::ptr_eq(m, previous));
            let mut core = self.internalCoreModule.write().unwrap();
            if core.as_ref().is_some_and(|m| Arc::ptr_eq(m, previous)) {
                *core = Some(moduleRef.clone());
            }
        }
        if let Some(dynamic) = factory.dynamicMetadata {
            old_dynamic.extend(
                self.dynamicModulesMetadata
                    .write()
                    .unwrap()
                    .insert(factory.token.clone(), dynamic),
            );
        }
        if self.isGlobalModule(&factory.metadata) {
            moduleRef.set_isGlobal(true);
            moduleRef.set_distance(usize::MAX);
            if !defer_global {
                self.addGlobalModule(moduleRef.clone());
            }
        }
        self.metadata_owners
            .write()
            .unwrap()
            .insert(factory.token.clone(), Arc::downgrade(&moduleRef));
        self.modules.set(factory.token, moduleRef.clone());
        if let Some(previous) = &previous {
            // Module override is a bootstrap operation, not a live instance hot swap.
            // Repair existing import links without changing their precedence.
            for other in self.modules.values() {
                if !Arc::ptr_eq(&other, &moduleRef) {
                    if previous.isGlobal() && !moduleRef.isGlobal() {
                        // The old edge may have been injected by global binding.
                        // Explicit imports are rebuilt by the scanner at bootstrap.
                        other.removeImport(previous);
                    } else {
                        other.replaceImport(previous, &moduleRef);
                    }
                }
            }
        }
        drop(_lock);
        if let Some(previous) = previous {
            self.retire_module(previous);
        }
        drop(old_metadata);
        drop(old_dynamic);
        AddModuleResult {
            moduleRef,
            inserted: true,
        }
    }
    pub async fn addDynamicMetadata(
        &self,
        token: &str,
        metadata: impl Into<Option<Arc<ModuleMetadata>>>,
    ) -> Result<(), String> {
        let metadata = metadata.into();
        self.atomic_configuration(async {
            self.add_dynamic_metadata_tracked(token, metadata, &[], &mut Vec::new())
                .await
        })
        .await
    }
    pub async fn add_dynamic_metadata_tracked(
        &self,
        token: &str,
        metadata: Option<Arc<ModuleMetadata>>,
        scope: &[String],
        inserted: &mut Vec<Arc<Module>>,
    ) -> Result<(), String> {
        self.graph_configuration_transaction(async {
            if let Some(metadata) = metadata {
                self.reconcileMetadataIndexes()?;
                if let Some(module) = self.modules.get(token) {
                    self.metadata_owners
                        .write()
                        .unwrap()
                        .insert(token.to_owned(), Arc::downgrade(&module));
                }
                let old = {
                    let _lock = self.mutation.lock().unwrap();
                    self.dynamicModulesMetadata
                        .write()
                        .unwrap()
                        .insert(token.into(), metadata.clone())
                };
                drop(old);
                self.register_dynamic_imports(Some(&metadata), scope, inserted)
                    .await?;
            }
            Ok(())
        })
        .await
    }
    async fn register_dynamic_imports(
        &self,
        metadata: Option<&ModuleMetadata>,
        scope: &[String],
        inserted: &mut Vec<Arc<Module>>,
    ) -> Result<(), String> {
        if let Some(metadata) = metadata {
            self.add_dynamic_modules_tracked(&metadata.imports, scope, inserted)
                .await?;
        }
        Ok(())
    }
    pub async fn addDynamicModules(
        &self,
        definitions: &[ModuleDefinition],
    ) -> Result<Vec<AddModuleResult>, String> {
        self.add_dynamic_modules_tracked(definitions, &[], &mut Vec::new())
            .await
    }
    /// Explicit atomic counterpart to the upstream-compatible all-settled batch.
    pub async fn addDynamicModulesAtomic(
        &self,
        definitions: &[ModuleDefinition],
    ) -> Result<Vec<AddModuleResult>, String> {
        self.atomic_configuration(async {
            self.add_dynamic_modules_tracked(definitions, &[], &mut Vec::new())
                .await
        })
        .await
    }
    pub async fn add_dynamic_modules_tracked(
        &self,
        definitions: &[ModuleDefinition],
        scope: &[String],
        inserted: &mut Vec<Arc<Module>>,
    ) -> Result<Vec<AddModuleResult>, String> {
        self.graph_configuration_transaction(async {
            ModuleDefinition::settle_imports(definitions).await;
            // Deterministic depth-first publication, all-settled error semantics.
            // Explicit frames avoid recursively polling a deep dynamic import graph.
            // Exit frames publish globals only after their descendants.
            // Keep the error count at entry so a failed subtree cannot
            // publish its parent, while successful siblings can still finish.
            enum Frame {
                Enter(ModuleDefinition, Vec<String>, bool),
                Exit(Arc<Module>, usize),
            }
            let mut failures = 0usize;
            let mut pending: Vec<_> = definitions
                .iter()
                .rev()
                .cloned()
                .map(|definition| Frame::Enter(definition, scope.to_vec(), true))
                .collect();
            let mut results = Vec::with_capacity(definitions.len());
            let mut first_error = None;
            while let Some(frame) = pending.pop() {
                let (definition, scope, top_level) = match frame {
                    Frame::Enter(d, s, top) => (d, s, top),
                    Frame::Exit(module, before) => {
                        if failures == before { self.try_add_global_module(module)?; }
                        continue;
                    }
                };
                let factory = match self.compile_module(Some(&definition), &scope).await {
                    Ok(factory) => factory,
                    Err(error) => {
                        failures += 1;
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                        continue;
                    }
                };
                let dynamic = factory.dynamicMetadata.clone();
                let result = self.setModule(factory, false, true);
                if result.inserted {
                    inserted.push(result.moduleRef.clone());
                    if result.moduleRef.isGlobal() {
                        pending.push(Frame::Exit(result.moduleRef.clone(), failures));
                    }
                    if let Some(metadata) = dynamic {
                        ModuleDefinition::settle_imports(&metadata.imports).await;
                        let mut child_scope = scope;
                        child_scope.push(result.moduleRef.name().to_owned());
                        pending.extend(
                            metadata
                                .imports
                                .iter()
                                .rev()
                                .cloned()
                                .map(|definition| Frame::Enter(definition, child_scope.clone(), false)),
                        );
                    }
                }
                if top_level {
                    results.push(result);
                }
            }
            first_error.map_or(Ok(results), Err)
        })
        .await
    }
    pub fn isGlobalModule(&self, metadata: &ModuleMetadata) -> bool {
        metadata.global
    }
    pub fn addGlobalModule(&self, module: Arc<Module>) {
        if let Err(error) = self.try_add_global_module(module) {
            self.logger().log(error);
        }
    }
    pub fn try_add_global_module(&self, module: Arc<Module>) -> Result<(), String> {
        let _writer = self.graph_write_lease()?;
        module.bind_graph(&self.modules.graph_state)?;
        let mut globals = self.globalModules.write().unwrap();
        if !globals.iter().any(|m| Arc::ptr_eq(m, &module)) {
            globals.push(module);
        }
        Ok(())
    }
    pub async fn addImport(
        &self,
        definition: &ModuleDefinition,
        token: &str,
    ) -> Result<(), String> {
        self.graph_configuration_transaction(async {
            if self.modules.has(token) {
                let related = self.compile_module(Some(definition), &[]).await?;
                let _lock = self.mutation.lock().unwrap();
                if let Some(module) = self.modules.get(token) {
                    let imported = self
                        .modules
                        .get(&related.token)
                        .ok_or_else(|| format!("unknown imported module {}", related.token))?;
                    module.tryAddImport(imported)?;
                }
            }
            Ok(())
        })
        .await
    }
    fn require_module(&self, token: &str) -> Result<Arc<Module>, String> {
        self.modules.get(token).ok_or_else(|| {
            crate::errors::exceptions::unknown_module_exception::UnknownModuleException::new(Some(
                token,
            ))
            .to_string()
        })
    }
    pub fn addProvider(
        &self,
        provider: impl Into<Option<NativeProvider>>,
        token: &str,
    ) -> Result<InjectionToken, String> {
        self.add_provider_with_subtype(provider, token, None)
    }
    pub fn add_provider_with_subtype(
        &self,
        provider: impl Into<Option<NativeProvider>>,
        token: &str,
        subtype: Option<crate::constants::EnhancerSubtype>,
    ) -> Result<InjectionToken, String> {
        let _writer = self.graph_write_lease()?;
        let provider = provider
            .into()
            .ok_or_else(|| self.circular_dependency(self.modules.get(token).as_deref()))?;
        let module = self.require_module(token)?;
        let mut registration = provider.registration;
        if let Some(entry) = provider.metadata.iter().rev().find(|item|
            item.method.is_none() && item.key == nest_common::constants::ENTRY_PROVIDER_WATERMARK
        ) {
            registration.entry = matches!(entry.value, nest_common::MetadataValue::Bool(true));
        }
        let wrapper = module.addProviderWithSubtype(registration, subtype);
        let key = wrapper.token.clone();
        if let Some(constructor) = provider.constructor {
            wrapper.set_native_constructor(constructor);
        }
        wrapper.set_lifecycle(provider.lifecycle);
        wrapper.set_native_metadata(provider.metadata);
        Ok(key)
    }
    pub fn addInjectable(
        &self,
        provider: impl Into<Option<NativeProvider>>,
        token: &str,
        host: Option<&InjectionToken>,
    ) -> Result<Arc<InstanceWrapper>, String> {
        self.add_injectable_with_subtype(provider, token, host, None)
    }
    pub fn add_injectable_with_subtype(
        &self,
        provider: impl Into<Option<NativeProvider>>,
        token: &str,
        host: Option<&InjectionToken>,
        subtype: Option<crate::constants::EnhancerSubtype>,
    ) -> Result<Arc<InstanceWrapper>, String> {
        let _writer = self.graph_write_lease()?;
        let module = self.require_module(token)?;
        let provider = provider
            .into()
            .ok_or_else(|| self.circular_dependency(Some(&module)))?;
        let wrapper = module.addInjectableWithSubtype(provider.registration, host, subtype);
        if let Some(constructor) = provider.constructor {
            wrapper.set_native_constructor(constructor);
        }
        wrapper.set_lifecycle(provider.lifecycle);
        wrapper.set_native_metadata(provider.metadata);
        Ok(wrapper)
    }
    pub fn addController(
        &self,
        provider: impl Into<Option<NativeProvider>>,
        token: &str,
    ) -> Result<(), String> {
        let _writer = self.graph_write_lease()?;
        let module = self.require_module(token)?;
        let provider = provider
            .into()
            .ok_or_else(|| self.circular_dependency(Some(&module)))?;
        let key = provider.registration.token.clone();
        module.addController(provider.registration);
        let wrapper = module
            .getWrapper(&key, HostCollection::Controllers)
            .unwrap();
        if let Some(constructor) = provider.constructor {
            wrapper.set_native_constructor(constructor);
        }
        wrapper.set_lifecycle(provider.lifecycle);
        wrapper.set_native_metadata(provider.metadata);
        Ok(())
    }
    pub fn addExportedProviderOrModule<'a>(
        &self,
        exported: impl Into<Option<&'a InjectionToken>>,
        token: &str,
    ) -> Result<(), String> {
        let _writer = self.graph_write_lease()?;
        let module = self.require_module(token)?;
        let exported = exported
            .into()
            .ok_or_else(|| self.circular_dependency(Some(&module)))?;
        module
            .addExportedProviderOrModule(exported)
            .map_err(|e| e.to_string())
    }
    fn circular_dependency(&self, module: Option<&Module>) -> String {
        crate::errors::exceptions::circular_dependency_exception::CircularDependencyException::new(
            module.map(Module::name),
        )
        .to_string()
    }
    pub fn clear(&self) {
        if let Err(error) = self.try_clear() {
            self.logger().log(error);
        }
    }
    pub fn try_clear(&self) -> Result<(), String> {
        self.remove_modules_inner(None)
    }
    pub fn removeModules(&self, modules: &[Arc<Module>]) {
        if let Err(error) = self.try_remove_modules(modules) {
            self.logger().log(error);
        }
    }
    pub fn try_remove_modules(&self, modules: &[Arc<Module>]) -> Result<(), String> {
        self.remove_modules_inner(Some(modules))
    }
    fn remove_modules_inner(&self, selected: Option<&[Arc<Module>]>) -> Result<(), String> {
        let _writer = self.graph_write_lease()?;
        self.reconcileMetadataIndexes()?;
        let mut retired = Vec::new();
        let mut retired_metadata = Vec::new();
        let mut released_refs = Vec::new();
        {
            let _lock = self.mutation.lock().unwrap();
            let modules =
                selected.map_or_else(|| self.modules.values(), |modules| modules.to_vec());
            for module in modules {
                let token = module.token();
                if !self
                    .modules
                    .get(&token)
                    .is_some_and(|m| Arc::ptr_eq(&m, &module))
                {
                    continue;
                }
                retired.extend(self.modules.delete(&token));
                self.metadata_owners.write().unwrap().remove(&token);
                retired_metadata.extend(self.metadata.write().unwrap().remove(&token));
                retired_metadata
                    .extend(self.dynamicModulesMetadata.write().unwrap().remove(&token));
                self.globalModules
                    .write()
                    .unwrap()
                    .retain(|m| !Arc::ptr_eq(m, &module));
                for other in self.modules.values() {
                    other.removeImport(&module);
                }
                let mut core = self.internalCoreModule.write().unwrap();
                if core.as_ref().is_some_and(|m| Arc::ptr_eq(m, &module)) {
                    *core = None;
                }
            }
            if selected.is_none() {
                self.metadata_owners.write().unwrap().clear();
                retired_metadata
                    .extend(std::mem::take(&mut *self.metadata.write().unwrap()).into_values());
                retired_metadata.extend(
                    std::mem::take(&mut *self.dynamicModulesMetadata.write().unwrap())
                        .into_values(),
                );
                released_refs.extend(std::mem::take(&mut *self.globalModules.write().unwrap()));
                released_refs.extend(self.internalCoreModule.write().unwrap().take());
            }
        }
        // The removed wrappers/metadata may own arbitrary Rust Drop implementations.
        for module in retired.drain(..) {
            self.retire_module(module);
        }
        drop(_writer);
        drop(retired_metadata);
        drop(retired);
        drop(released_refs);
        Ok(())
    }
    pub fn replace(
        &self,
        token: &InjectionToken,
        provider: impl Into<ProviderOverride>,
        isProvider: bool,
    ) {
        if let Err(error) = self.try_replace(token, provider, isProvider) {
            self.logger().log(error);
        }
    }
    pub fn try_replace(
        &self,
        token: &InjectionToken,
        provider: impl Into<ProviderOverride>,
        isProvider: bool,
    ) -> Result<(), String> {
        let _writer = self.graph_write_lease()?;
        let provider = provider.into();
        for module in self.modules.values() {
            module.replace(token, provider.clone(), isProvider);
        }
        Ok(())
    }
    pub fn bindGlobalScope(&self) {
        let Ok(_writer) = self.graph_write_lease() else {
            self.logger()
                .log("container graph is busy; global scope binding rejected");
            return;
        };
        for module in self.modules.values() {
            self.bindGlobalsToImports(&module);
        }
    }
    pub fn bindGlobalsToImports(&self, module: &Arc<Module>) {
        let Ok(_writer) = self.graph_write_lease() else {
            self.logger()
                .log("container graph is busy; global import binding rejected");
            return;
        };
        if let Err(error) = self.reconcileMetadataIndexes() {
            self.logger().log(error);
            return;
        }
        let globals = self.globalModules.read().unwrap().clone();
        for global in globals {
            self.bindGlobalModuleToModule(module, &global);
        }
    }
    pub fn bindGlobalModuleToModule(&self, target: &Arc<Module>, global: &Arc<Module>) {
        let Ok(_writer) = self.graph_write_lease() else {
            self.logger()
                .log("container graph is busy; global module binding rejected");
            return;
        };
        if !Arc::ptr_eq(target, global)
            && !self
                .getInternalCoreModuleRef()
                .is_some_and(|m| Arc::ptr_eq(&m, target))
            && let Err(error) = target.tryAddImport(global.clone())
        {
            self.logger().log(error);
        }
    }
    pub fn registerCoreModuleRef(&self, module: Arc<Module>) {
        if let Err(error) = self.tryRegisterCoreModuleRef(module) {
            self.logger().log(error);
        }
    }
    pub fn tryRegisterCoreModuleRef(&self, module: Arc<Module>) -> Result<(), String> {
        let _writer = self.graph_write_lease()?;
        module.bind_graph(&self.modules.graph_state)?;
        *self.internalCoreModule.write().unwrap() = Some(module);
        Ok(())
    }
    pub fn registerRequestProvider(
        &self,
        request: Instance,
        contextId: &ContextId,
    ) -> Result<(), String> {
        let _graph = self.tryGraphRead()?;
        let wrapper = self
            .getInternalCoreModuleRef()
            .and_then(|m| m.getProviderByKey(&InjectionToken::named(crate::router::REQUEST)))
            .ok_or("REQUEST provider unavailable")?;
        wrapper.setInstanceByContextId(
            contextId,
            InstancePerContext {
                instance: Some(request),
                isResolved: true,
                ..Default::default()
            },
            None,
        );
        Ok(())
    }
    fn shouldInitOnPreview(&self, token: &InjectionToken) -> bool {
        matches!(token,InjectionToken::Type(id) if InitializeOnPreviewAllowlist::has(*id))
    }
}
