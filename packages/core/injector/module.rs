use super::container::{GraphReadGuard, GraphWriteLease, GraphWriteState, InstanceDecorator};
use super::instance_wrapper::{
    InjectionToken, Instance, InstancePerContext, InstanceWrapper, InstanceWrapperMetadata,
    Metatype, Provider, ProviderOverride, Scope, WrapperScanSnapshot,
};
use crate::constants::EnhancerSubtype;
use crate::errors::exceptions::runtime_exception::RuntimeException;
use crate::errors::exceptions::unknown_export_exception::UnknownExportException;
use crate::inspector::uuid_factory::UuidFactory;
use crate::interfaces::module_definition_interface::ModuleDefinition;
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex, RwLock, Weak,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

// Coarse invalidation across module graphs (including standalone modules).
// A lookup cache is owned by each Injector, never by this global counter.
// Mutation publishes the revision before releasing its registry write lock.
static PROVIDER_GRAPH_REVISION: AtomicU64 = AtomicU64::new(1);
fn advance_provider_graph_revision() {
    PROVIDER_GRAPH_REVISION
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
        .expect("provider graph revision exhausted");
}

pub type WrapperCollection = Vec<(InjectionToken, Arc<InstanceWrapper>)>;
#[derive(Clone, Default)]
struct Collection {
    entries: WrapperCollection,
    indices: HashMap<InjectionToken, usize>,
}
impl Collection {
    fn insert(
        &mut self,
        token: InjectionToken,
        wrapper: Arc<InstanceWrapper>,
    ) -> Option<Arc<InstanceWrapper>> {
        if let Some(index) = self.indices.get(&token) {
            Some(std::mem::replace(&mut self.entries[*index].1, wrapper))
        } else {
            self.indices.insert(token.clone(), self.entries.len());
            self.entries.push((token, wrapper));
            None
        }
    }
    fn get(&self, token: &InjectionToken) -> Option<Arc<InstanceWrapper>> {
        self.indices.get(token).map(|i| self.entries[*i].1.clone())
    }
    fn by_id(&self, id: &str) -> Option<Arc<InstanceWrapper>> {
        self.entries
            .iter()
            .find(|(_, w)| w.id() == id)
            .map(|(_, w)| w.clone())
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostCollection {
    Providers,
    Injectables,
    Controllers,
    Middlewares,
}

/// Native registration descriptor. The Injector executes the associated factory;
/// the module itself owns registration and wrapper metadata.
#[derive(Clone)]
pub struct ProviderRegistration {
    pub token: InjectionToken,
    pub name: String,
    pub provider: Provider,
    pub scope: Scope,
    pub durable: Option<bool>,
    pub custom: bool,
    pub entry: bool,
}
impl ProviderRegistration {
    pub fn class<T: 'static>(name: impl Into<String>, scope: Scope, durable: Option<bool>) -> Self {
        Self {
            token: InjectionToken::reflected::<T>(),
            name: name.into(),
            provider: Provider::Class {
                metatype: Metatype::Class {
                    type_id: std::any::TypeId::of::<T>(),
                    prototype: None,
                },
                scope,
                durable,
            },
            scope,
            durable,
            custom: false,
            entry: false,
        }
    }
    /// A provider descriptor requires one complete typed `Provider` variant.
    /// Missing and null JavaScript use* fields are rejected by the Rust type
    /// system instead of becoming runtime-invalid objects:
    ///
    /// ```compile_fail
    /// use nest_core::injector::instance_wrapper::{Provider, Scope};
    /// let _ = Provider::Class { metatype: None, scope: Scope::DEFAULT, durable: None };
    /// ```
    ///
    /// ```compile_fail
    /// use nest_core::injector::instance_wrapper::Provider;
    /// let _ = Provider::Existing(None);
    /// ```
    ///
    /// ```compile_fail
    /// use nest_core::injector::instance_wrapper::Provider;
    /// let _ = Provider::Factory { inject: None };
    /// ```
    ///
    /// ```compile_fail
    /// use nest_core::injector::{instance_wrapper::InjectionToken, module::ProviderRegistration};
    /// let _ = ProviderRegistration::custom(InjectionToken::named("missing"), "missing");
    /// ```
    pub fn custom(token: InjectionToken, name: impl Into<String>, provider: Provider) -> Self {
        let (scope, durable) = match &provider {
            Provider::Class { scope, durable, .. } => (*scope, *durable),
            _ => (Scope::DEFAULT, None),
        };
        Self {
            token,
            name: name.into(),
            provider,
            scope,
            durable,
            custom: true,
            entry: false,
        }
    }
}

/// Native equivalents of the upstream export union. Provider descriptors export
/// their injection token; dynamic modules export their class token, not an
/// opaque per-registration module key.
pub enum ExportedUnit<'a> {
    Token(&'a InjectionToken),
    Provider(&'a ProviderRegistration),
    Module(&'a ModuleDefinition),
}
impl<'a> From<&'a InjectionToken> for ExportedUnit<'a> {
    fn from(value: &'a InjectionToken) -> Self {
        Self::Token(value)
    }
}
impl<'a> From<&'a ProviderRegistration> for ExportedUnit<'a> {
    fn from(value: &'a ProviderRegistration) -> Self {
        Self::Provider(value)
    }
}
impl<'a> From<&'a ModuleDefinition> for ExportedUnit<'a> {
    fn from(value: &'a ModuleDefinition) -> Self {
        Self::Module(value)
    }
}

/// Registration journal for a pre-existing module. Replacement wrappers are
/// retired only on commit, so rollback preserves their identities and slots.
/// Only the scanner holds this journal; live mutation must not overlap scans.
struct ModuleScanSnapshot {
    imports: Vec<Weak<Module>>,
    providers: Collection,
    injectables: Collection,
    controllers: Collection,
    middlewares: Collection,
    entry_keys: Vec<InjectionToken>,
    exports: Vec<InjectionToken>,
    controller_ids: HashMap<InjectionToken, String>,
    distance: usize,
    is_global: bool,
    init_on_preview: bool,
    wrappers: Vec<(Arc<InstanceWrapper>, WrapperScanSnapshot)>,
}
pub(crate) struct ModuleScanTransaction {
    module: Arc<Module>,
    snapshot: Option<ModuleScanSnapshot>,
}
impl ModuleScanTransaction {
    pub(crate) fn commit(mut self) {
        drop(self.snapshot.take());
        let retired = self
            .module
            .scan_retired
            .lock()
            .unwrap()
            .take()
            .unwrap_or_default();
        self.module.detach_unregistered(retired);
    }
}
impl Drop for ModuleScanTransaction {
    fn drop(&mut self) {
        let Some(snapshot) = self.snapshot.take() else {
            return;
        };
        let mut retired = self
            .module
            .scan_retired
            .lock()
            .unwrap()
            .take()
            .unwrap_or_default();
        *self.module.imports.write().unwrap() = snapshot.imports;
        for (collection, old) in [
            (&self.module.providers, snapshot.providers),
            (&self.module.injectables, snapshot.injectables),
            (&self.module.controllers, snapshot.controllers),
            (&self.module.middlewares, snapshot.middlewares),
        ] {
            retired.extend(
                std::mem::replace(&mut *collection.write().unwrap(), old)
                    .entries
                    .into_iter()
                    .map(|(_, w)| w),
            );
        }
        *self.module.entryProviderKeys.write().unwrap() = snapshot.entry_keys;
        *self.module.exports.write().unwrap() = snapshot.exports;
        *self.module.controllerIds.write().unwrap() = snapshot.controller_ids;
        self.module.set_distance(snapshot.distance);
        self.module.set_isGlobal(snapshot.is_global);
        self.module.set_initOnPreview(snapshot.init_on_preview);
        for (wrapper, state) in snapshot.wrappers {
            wrapper.restore_scan_snapshot(state);
        }
        advance_provider_graph_revision();
        self.module.detach_unregistered(retired);
    }
}
// Binding is synchronized independently of collections. A module cannot be
// attached to a registry while an unbound mutation is in flight, or be shared
// between distinct live application registries. The weak binding avoids
// retaining a dropped container and permits explicit reuse after its drop.
#[derive(Default)]
struct BindingState {
    state: Weak<Mutex<GraphWriteState>>,
    edits: usize,
    // Weak ownership constraints survive pre-registration links. Keeping a
    // constraint until either endpoint is dropped prevents a detached handle
    // from being rebound to a different live application behind another edge.
    links: Vec<Weak<ModuleGraphBinding>>,
}
static GRAPH_BINDING_MUTATION: Mutex<()> = Mutex::new(());
/// Module and its registered wrappers share this binding. Wrappers created
/// before registry attachment automatically participate in the same gate.
#[derive(Default)]
pub(crate) struct ModuleGraphBinding(Mutex<BindingState>);
pub(crate) struct ModuleEditLease<'a> {
    binding: &'a ModuleGraphBinding,
    _graph: Option<GraphWriteLease>,
}
impl Drop for ModuleEditLease<'_> {
    fn drop(&mut self) {
        self.binding.0.lock().unwrap().edits -= 1;
    }
}
impl ModuleGraphBinding {
    fn bind(self: &Arc<Self>, graph: &Arc<Mutex<GraphWriteState>>) -> Result<(), String> {
        // All new edits and link operations synchronize with attachment. No
        // graph writer admission (which can wait) is acquired under this lock.
        let _binding = GRAPH_BINDING_MUTATION.lock().unwrap();
        let mut stack = vec![self.clone()];
        let mut seen = HashSet::new();
        let mut component = Vec::new();
        while let Some(current) = stack.pop() {
            if !seen.insert(Arc::as_ptr(&current)) {
                continue;
            }
            let binding = current.0.lock().unwrap();
            if let Some(existing) = binding.state.upgrade() {
                if !Arc::ptr_eq(&existing, graph) {
                    return Err("module graph contains a link to another live application".into());
                }
            } else if binding.edits != 0 {
                return Err(
                    "module or wrapper has an active unbound edit; retry attachment".into(),
                );
            }
            stack.extend(binding.links.iter().filter_map(Weak::upgrade));
            drop(binding);
            component.push(current);
        }
        // Validate the complete connected component before publishing any
        // binding. Prebuilt standalone cycles can attach as a single unit.
        for current in component {
            current.0.lock().unwrap().state = Arc::downgrade(graph);
        }
        Ok(())
    }
    pub(crate) fn connect(left: &Arc<Self>, right: &Arc<Self>) -> Result<(), String> {
        if Arc::ptr_eq(left, right) {
            return Ok(());
        }
        let _binding = GRAPH_BINDING_MUTATION.lock().unwrap();
        let mut l = left.0.lock().unwrap();
        let mut r = right.0.lock().unwrap();
        match (l.state.upgrade(), r.state.upgrade()) {
            (Some(a), Some(b)) if Arc::ptr_eq(&a, &b) => {}
            (None, None) => {}
            (Some(_), Some(_)) => {
                return Err("cannot link modules or wrappers in distinct live graphs".into());
            }
            _ => return Err("attach both endpoints to the same graph before linking".into()),
        }
        fn remember(links: &mut Vec<Weak<ModuleGraphBinding>>, other: &Arc<ModuleGraphBinding>) {
            links.retain(|link| link.strong_count() != 0);
            let target = Arc::downgrade(other);
            if !links.iter().any(|link| Weak::ptr_eq(link, &target)) {
                links.push(target);
            }
        }
        remember(&mut l.links, right);
        remember(&mut r.links, left);
        Ok(())
    }
    pub(crate) fn edit(&self) -> Result<ModuleEditLease<'_>, String> {
        let state = {
            let _binding = GRAPH_BINDING_MUTATION.lock().unwrap();
            let mut binding = self.0.lock().unwrap();
            binding.edits = binding
                .edits
                .checked_add(1)
                .ok_or("too many module edits")?;
            binding.state.upgrade()
        };
        // A peer writer may need this same binding in a nested edit. Never
        // wait for writer admission while holding either binding mutex.
        match state.as_ref().map(GraphWriteLease::acquire).transpose() {
            Ok(graph) => Ok(ModuleEditLease {
                binding: self,
                _graph: graph,
            }),
            Err(error) => {
                self.0.lock().unwrap().edits -= 1;
                Err(error)
            }
        }
    }
    pub(crate) fn read(&self) -> Result<Option<GraphReadGuard>, String> {
        let binding = self.0.lock().unwrap();
        binding
            .state
            .upgrade()
            .as_ref()
            .map(GraphReadGuard::acquire)
            .transpose()
    }
    pub(crate) fn belongs_to(&self, graph: &Arc<Mutex<GraphWriteState>>) -> bool {
        self.0
            .lock()
            .unwrap()
            .state
            .upgrade()
            .is_none_or(|owner| Arc::ptr_eq(&owner, graph))
    }
    pub(crate) fn managed(&self) -> bool {
        self.0.lock().unwrap().state.upgrade().is_some()
    }
}
pub struct Module {
    graph_binding: Arc<ModuleGraphBinding>,
    id: String,
    instanceDecorator: Option<InstanceDecorator>,
    token: RwLock<String>,
    name: String,
    metatype: InjectionToken,
    imports: RwLock<Vec<Weak<Module>>>,
    providers: RwLock<Collection>,
    injectables: RwLock<Collection>,
    controllers: RwLock<Collection>,
    middlewares: RwLock<Collection>,
    // Keep the module lookup live without retaining callbacks that capture their ModuleRef.
    middlewareView: RwLock<Weak<crate::middleware::container::MiddlewareCollection>>,
    entryProviderKeys: RwLock<Vec<InjectionToken>>,
    exports: RwLock<Vec<InjectionToken>>,
    controllerIds: RwLock<HashMap<InjectionToken, String>>,
    distance: AtomicUsize,
    initOnPreview: AtomicBool,
    bootstrapReady: AtomicBool,
    isGlobal: AtomicBool,
    scan_retired: Mutex<Option<Vec<Arc<InstanceWrapper>>>>,
}
impl Drop for Module {
    fn drop(&mut self) {
        // Imports are Weak, so an intermediate module can disappear without
        // an explicit removeImport call.
        advance_provider_graph_revision();
    }
}
impl Module {
    pub(crate) fn bind_graph(&self, graph: &Arc<Mutex<GraphWriteState>>) -> Result<(), String> {
        self.graph_binding.bind(graph)
    }
    pub fn tryGraphRead(&self) -> Result<Option<GraphReadGuard>, String> {
        self.graph_binding.read()
    }
    pub(crate) fn belongs_to_graph(&self, graph: &Arc<Mutex<GraphWriteState>>) -> bool {
        self.graph_binding.belongs_to(graph)
    }
    fn edit_lease(&self) -> Result<ModuleEditLease<'_>, String> {
        self.graph_binding.edit()
    }
    /// Fail-fast checked entry point for configuration of a managed module.
    /// Keeps structural readers/transactions out for the complete synchronous
    /// operation and serializes peer writers on managed modules. No rollback
    /// is implied. Do not wait on another graph from the callback.
    pub fn tryEdit<T>(&self, edit: impl FnOnce(&Self) -> T) -> Result<T, String> {
        let _lease = self.edit_lease()?;
        Ok(edit(self))
    }
    fn require_edit(&self) -> ModuleEditLease<'_> {
        self.edit_lease()
            .expect("managed module graph edit rejected; use tryEdit for a fallible API")
    }
    pub(crate) fn begin_scan(self: &Arc<Self>) -> Option<ModuleScanTransaction> {
        let _edit = self.require_edit();
        let mut retired = self.scan_retired.lock().unwrap();
        if retired.is_some() {
            return None;
        }
        let providers = self.providers.read().unwrap().clone();
        let injectables = self.injectables.read().unwrap().clone();
        let controllers = self.controllers.read().unwrap().clone();
        let middlewares = self.middlewares.read().unwrap().clone();
        // Snapshot structural metadata for ready wrappers too. Restoring these
        // descriptors does not replace the actual resolved instance slots.
        let wrappers = {
            let mut seen = HashSet::new();
            [&providers, &injectables, &controllers, &middlewares]
                .into_iter()
                .flat_map(|c| c.entries.iter())
                .filter(|(_, w)| seen.insert(Arc::as_ptr(w) as usize))
                .map(|(_, w)| (w.clone(), w.scan_snapshot()))
                .collect()
        };
        let snapshot = ModuleScanSnapshot {
            imports: self.imports.read().unwrap().clone(),
            providers,
            injectables,
            controllers,
            middlewares,
            wrappers,
            entry_keys: self.entryProviderKeys.read().unwrap().clone(),
            exports: self.exports.read().unwrap().clone(),
            controller_ids: self.controllerIds.read().unwrap().clone(),
            distance: self.distance(),
            is_global: self.isGlobal(),
            init_on_preview: self.initOnPreview(),
        };
        *retired = Some(Vec::new());
        Some(ModuleScanTransaction {
            module: self.clone(),
            snapshot: Some(snapshot),
        })
    }
    fn retire_wrapper(&self, wrapper: Arc<InstanceWrapper>) {
        let mut journal = self.scan_retired.lock().unwrap();
        if let Some(retired) = journal.as_mut() {
            retired.push(wrapper);
            return;
        }
        drop(journal);
        wrapper.detachFromDependencies();
    }
    fn detach_unregistered(&self, retired: Vec<Arc<InstanceWrapper>>) {
        let active = self
            .providers()
            .into_iter()
            .chain(self.injectables())
            .chain(self.controllers())
            .chain(self.middlewares())
            .map(|(_, w)| Arc::as_ptr(&w) as usize)
            .collect::<HashSet<_>>();
        let mut seen = HashSet::new();
        for wrapper in retired {
            let ptr = Arc::as_ptr(&wrapper) as usize;
            if !active.contains(&ptr) && seen.insert(ptr) {
                wrapper.detachFromDependencies();
            }
        }
    }
    pub(crate) fn provider_graph_revision() -> u64 {
        PROVIDER_GRAPH_REVISION.load(Ordering::Acquire)
    }
    pub fn new<T: 'static>(name: impl Into<String>) -> Arc<Self> {
        let name = name.into();
        let registration = ProviderRegistration::class::<T>(&name, Scope::DEFAULT, None);
        Self::from_registration(registration)
    }
    pub fn from_registration(registration: ProviderRegistration) -> Arc<Self> {
        Self::from_registration_with_decorator(registration, None)
    }
    /// The owning container supplies its immutable application-local decorator
    /// before the module is published, even before dependency scanning.
    pub(crate) fn from_registration_with_decorator(
        registration: ProviderRegistration,
        instanceDecorator: Option<InstanceDecorator>,
    ) -> Arc<Self> {
        let name = registration.name.clone();
        let module = Arc::new(Self {
            graph_binding: Arc::new(ModuleGraphBinding::default()),
            id: Self::generateUuid(&name),
            instanceDecorator,
            token: RwLock::new(String::new()),
            name: name.clone(),
            metatype: registration.token.clone(),
            imports: RwLock::new(Vec::new()),
            providers: RwLock::new(Collection::default()),
            injectables: RwLock::new(Collection::default()),
            controllers: RwLock::new(Collection::default()),
            middlewares: RwLock::new(Collection::default()),
            middlewareView: RwLock::new(Weak::new()),
            entryProviderKeys: RwLock::new(Vec::new()),
            exports: RwLock::new(Vec::new()),
            controllerIds: RwLock::new(HashMap::new()),
            distance: AtomicUsize::new(0),
            initOnPreview: AtomicBool::new(false),
            bootstrapReady: AtomicBool::new(false),
            isGlobal: AtomicBool::new(false),
            scan_retired: Mutex::new(None),
        });
        module.addModuleAsProvider(registration);
        module
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn token(&self) -> String {
        self.token.read().unwrap().clone()
    }
    pub fn set_token(&self, token: impl Into<String>) {
        self.trySetToken(token).expect("module token edit rejected");
    }
    pub fn trySetToken(&self, token: impl Into<String>) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        let token = token.into();
        let managed = self.graph_binding.managed();
        let mut current = self.token.write().unwrap();
        if managed && *current != token {
            return Err("cannot change the token of a managed module".into());
        }
        *current = token;
        Ok(())
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn isGlobal(&self) -> bool {
        self.isGlobal.load(Ordering::Acquire)
    }
    pub fn set_isGlobal(&self, value: bool) {
        let _edit = self.require_edit();
        self.isGlobal.store(value, Ordering::Release);
    }
    pub fn initOnPreview(&self) -> bool {
        self.initOnPreview.load(Ordering::Acquire)
    }
    pub fn set_initOnPreview(&self, value: bool) {
        let _edit = self.require_edit();
        self.initOnPreview.store(value, Ordering::Release);
    }
    pub fn providers(&self) -> WrapperCollection {
        self.providers.read().unwrap().entries.clone()
    }
    pub fn injectables(&self) -> WrapperCollection {
        self.injectables.read().unwrap().entries.clone()
    }
    pub fn controllers(&self) -> WrapperCollection {
        self.controllers.read().unwrap().entries.clone()
    }
    pub(crate) fn bindMiddlewareView(&self, view: &Arc<crate::middleware::container::MiddlewareCollection>) {
        *self.middlewareView.write().unwrap() = Arc::downgrade(view);
    }
    pub(crate) fn clearMiddlewareView(&self, view: &Arc<crate::middleware::container::MiddlewareCollection>) {
        let mut current = self.middlewareView.write().unwrap();
        if current.as_ptr() == Arc::as_ptr(view) {
            *current = Weak::new();
        }
    }
    pub(crate) fn localMiddlewares(&self) -> WrapperCollection {
        self.middlewares.read().unwrap().entries.clone()
    }
    pub fn middlewares(&self) -> WrapperCollection {
        let view = self.middlewareView.read().unwrap().upgrade();
        let Some(view) = view else { return self.localMiddlewares() };
        let mut entries: crate::middleware::container::MiddlewareCollection =
            self.localMiddlewares().into_iter().collect();
        entries.extend(view.iter().map(|(key, wrapper)| (key.clone(), wrapper.clone())));
        entries.into_iter().collect()
    }
    pub fn imports(&self) -> Vec<Arc<Module>> {
        self.imports
            .read()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }
    pub fn entryProviders(&self) -> Vec<Arc<InstanceWrapper>> {
        let keys = self.entryProviderKeys.read().unwrap().clone();
        let providers = self.providers.read().unwrap();
        keys.iter().filter_map(|key| providers.get(key)).collect()
    }
    pub fn exports(&self) -> Vec<InjectionToken> {
        self.exports.read().unwrap().clone()
    }
    pub fn instance(&self) -> Result<Option<Instance>, RuntimeException> {
        self.getProviderByKey(&self.metatype)
            .map(|wrapper| wrapper.instance())
            .ok_or_else(RuntimeException::default)
    }
    pub fn isInstantiated(&self) -> bool {
        self.instance().ok().flatten().is_some()
    }
    // Unlike isInstantiated (the module class slot), this marker indicates
    // successful completion of all bootstrap phases, including preview.
    pub(crate) fn is_bootstrap_ready(&self) -> bool {
        self.bootstrapReady.load(Ordering::Acquire)
    }
    pub(crate) fn set_bootstrap_ready(&self, value: bool) {
        self.bootstrapReady.store(value, Ordering::Release);
    }
    pub fn metatype(&self) -> &InjectionToken {
        &self.metatype
    }
    pub fn distance(&self) -> usize {
        self.distance.load(Ordering::Acquire)
    }
    pub fn set_distance(&self, distance: usize) {
        let _edit = self.require_edit();
        self.distance.store(distance, Ordering::Release);
    }
    fn collection(&self, collection: HostCollection) -> &RwLock<Collection> {
        match collection {
            HostCollection::Providers => &self.providers,
            HostCollection::Injectables => &self.injectables,
            HostCollection::Controllers => &self.controllers,
            HostCollection::Middlewares => &self.middlewares,
        }
    }
    fn make_wrapper(&self, registration: &ProviderRegistration) -> Arc<InstanceWrapper> {
        self.makeWrapperWithId(registration, None, Some(self.graph_binding.clone()))
    }
    pub(crate) fn createTemporaryWrapper(
        &self,
        registration: &ProviderRegistration,
    ) -> Arc<InstanceWrapper> {
        // A ModuleRef.create wrapper is not a graph node; do not allocate a
        // deterministic UUID or register a temporary module in the container.
        self.makeWrapperWithId(registration, Some(UuidFactory::random_id()), None)
    }
    fn makeWrapperWithId(
        &self,
        registration: &ProviderRegistration,
        id: Option<String>,
        binding: Option<Arc<ModuleGraphBinding>>,
    ) -> Arc<InstanceWrapper> {
        let mut m = InstanceWrapperMetadata::new(registration.token.clone(), &registration.name);
        m.hostName = self.name.clone();
        m.id = id;
        m.scope = registration.scope;
        m.durable = registration.durable;
        match &registration.provider {
            Provider::Class { metatype, .. } => m.metatype = Some(metatype.clone()),
            Provider::Value(value) => {
                m.scope = Scope::DEFAULT;
                m.instance = InstancePerContext {
                    instance: Some(value.clone()),
                    isResolved: true,
                    ..Default::default()
                };
            }
            Provider::Factory { inject } => {
                m.metatype = Some(Metatype::Factory);
                m.inject = Some(inject.clone());
            }
            Provider::Existing(token) => {
                m.metatype = Some(Metatype::Factory);
                m.inject = Some(vec![token.clone()]);
                m.isAlias = true;
                // Preserve explicitly registered alias scope. Most aliases
                // default to DEFAULT; APP_* class aliases infer their scope
                // after the entire module graph has been scanned.
            }
        }
        InstanceWrapper::new_bound(m, binding)
    }
    fn register(
        &self,
        registration: &ProviderRegistration,
        collection: HostCollection,
    ) -> Arc<InstanceWrapper> {
        self.registerWithSubtype(registration, collection, None)
    }

    fn registerWithSubtype(
        &self,
        registration: &ProviderRegistration,
        collection: HostCollection,
        subtype: Option<EnhancerSubtype>,
    ) -> Arc<InstanceWrapper> {
        let _edit = self.require_edit();
        let wrapper = self.make_wrapper(registration);
        wrapper.set_enhancer_subtype(subtype);
        let old = {
            let mut entries = self.collection(collection).write().unwrap();
            let old = entries.insert(registration.token.clone(), wrapper.clone());
            if collection == HostCollection::Providers {
                advance_provider_graph_revision();
            }
            old
        };
        if let Some(old) = old {
            self.retire_wrapper(old);
        }
        wrapper
    }

    fn decorateValue(&self, value: Instance) -> Instance {
        let Some(decorator) = self.instanceDecorator.clone() else {
            return value;
        };
        let decorate = crate::helpers::safe_instance_decorator::makeSafeInstanceDecorator(
            move |original: Instance| {
                let type_id = original.as_ref().type_id();
                let decorated = decorator(original)?;
                if decorated.as_ref().type_id() != type_id {
                    return Err("instanceDecorator returned an incompatible concrete type".into());
                }
                Ok(decorated)
            },
        );
        decorate(value)
    }

    fn registerCustomProvider(
        &self,
        provider: &ProviderRegistration,
        collection: HostCollection,
        subtype: Option<EnhancerSubtype>,
    ) -> Arc<InstanceWrapper> {
        let _edit = self.require_edit();
        // Value providers are already resolved, so their decorator must run at
        // registration rather than in the Injector's constructor pipeline.
        // Never call application code while a collection mutex is held.
        if let Provider::Value(value) = &provider.provider {
            let mut registration = provider.clone();
            registration.provider = Provider::Value(self.decorateValue(value.clone()));
            self.registerWithSubtype(&registration, collection, subtype)
        } else {
            self.registerWithSubtype(provider, collection, subtype)
        }
    }
    pub fn addCoreProviders(self: &Arc<Self>, container: &Arc<super::container::NestContainer>) {
        let _edit = self.require_edit();
        self.addModuleRef(container);
        self.addApplicationConfig(container.applicationConfig());
    }
    pub fn addModuleRef(self: &Arc<Self>, container: &Arc<super::container::NestContainer>) {
        use super::module_ref::ModuleRef;
        self.register(
            &ProviderRegistration::custom(
                InjectionToken::of::<ModuleRef>(),
                "ModuleRef",
                Provider::Value(Arc::new(self.createModuleReferenceType(container))),
            ),
            HostCollection::Providers,
        );
    }
    pub fn createModuleReferenceType(
        self: &Arc<Self>,
        container: &Arc<super::container::NestContainer>,
    ) -> super::module_ref::ModuleRef {
        super::module_ref::ModuleRef::new(container, self)
    }
    pub fn addApplicationConfig(&self, config: Arc<crate::application_config::ApplicationConfig>) {
        self.register(
            &ProviderRegistration::custom(
                InjectionToken::of::<crate::application_config::ApplicationConfig>(),
                "ApplicationConfig",
                Provider::Value(config),
            ),
            HostCollection::Providers,
        );
    }
    pub fn addModuleAsProvider(&self, registration: ProviderRegistration) {
        assert_eq!(&registration.token, self.metatype());
        self.register(&registration, HostCollection::Providers);
    }
    pub fn addProvider(&self, provider: ProviderRegistration) -> InjectionToken {
        self.addProviderWithSubtype(provider, None).token.clone()
    }

    /// Native equivalent of the upstream enhancer subtype overload. Return the
    /// exact wrapper inserted so a container need not re-read a mutable map.
    pub(crate) fn addProviderWithSubtype(
        &self,
        provider: ProviderRegistration,
        subtype: Option<EnhancerSubtype>,
    ) -> Arc<InstanceWrapper> {
        let _edit = self.require_edit();
        let token = provider.token.clone();
        let wrapper = if self.isCustomProvider(&provider) {
            self.registerCustomProvider(&provider, HostCollection::Providers, subtype)
        } else {
            // Construct the candidate outside the lock. A rejected candidate
            // is dropped after the lock, including any application payload.
            let candidate = self.make_wrapper(&provider);
            candidate.set_enhancer_subtype(subtype);
            let (wrapper, old) = {
                let mut collection = self.providers.write().unwrap();
                let existing = collection.get(&token);
                if (self.isTransientProvider(&provider) || self.isRequestScopeProvider(&provider))
                    && let Some(wrapper) = existing
                {
                    if subtype.is_some() {
                        wrapper.set_enhancer_subtype(subtype);
                    }
                    (wrapper, None)
                } else {
                    let old = collection.insert(token.clone(), candidate.clone());
                    advance_provider_graph_revision();
                    (candidate, old)
                }
            };
            if let Some(old) = old {
                self.retire_wrapper(old);
            }
            wrapper
        };
        if self.isEntryProvider(&provider) {
            let mut keys = self.entryProviderKeys.write().unwrap();
            if !keys.contains(&token) {
                keys.push(token);
            }
        }
        wrapper
    }
    pub fn addInjectable(
        &self,
        provider: ProviderRegistration,
        host: Option<&InjectionToken>,
    ) -> Arc<InstanceWrapper> {
        self.addInjectableWithSubtype(provider, host, None)
    }

    pub fn addInjectableWithSubtype(
        &self,
        provider: ProviderRegistration,
        host: Option<&InjectionToken>,
        subtype: Option<EnhancerSubtype>,
    ) -> Arc<InstanceWrapper> {
        let _edit = self.require_edit();
        let wrapper = if self.isCustomProvider(&provider) {
            // Custom descriptors are registered directly. Only class injectables
            // acquire an implicit enhancer edge from the host.
            return self.registerCustomProvider(&provider, HostCollection::Injectables, subtype);
        } else {
            let candidate = self.make_wrapper(&provider);
            candidate.set_enhancer_subtype(subtype);
            let wrapper = {
                let mut collection = self.injectables.write().unwrap();
                if let Some(wrapper) = collection.get(&provider.token) {
                    wrapper
                } else {
                    collection.insert(provider.token.clone(), candidate.clone());
                    candidate.clone()
                }
            };
            if subtype.is_some() {
                wrapper.set_enhancer_subtype(subtype);
            }
            wrapper
        };
        if let Some(host) = host {
            let host_wrapper = self
                .controllers
                .read()
                .unwrap()
                .get(host)
                .or_else(|| self.getProviderByKey(host));
            if let Some(host_wrapper) = host_wrapper {
                host_wrapper.addEnhancerMetadata(wrapper.clone());
            }
        }
        wrapper
    }
    pub fn isCustomProvider(&self, provider: &ProviderRegistration) -> bool {
        provider.custom
    }
    pub fn isCustomClass(&self, provider: &ProviderRegistration) -> bool {
        matches!(provider.provider, Provider::Class { .. })
    }
    pub fn isCustomValue(&self, provider: &ProviderRegistration) -> bool {
        matches!(provider.provider, Provider::Value(_))
    }
    pub fn isCustomFactory(&self, provider: &ProviderRegistration) -> bool {
        matches!(provider.provider, Provider::Factory { .. })
    }
    pub fn isCustomUseExisting(&self, provider: &ProviderRegistration) -> bool {
        matches!(provider.provider, Provider::Existing(_))
    }
    /// The Provider enum makes a missing use* branch unrepresentable.
    pub fn addCustomProvider(
        &self,
        provider: &ProviderRegistration,
        collection: HostCollection,
    ) -> InjectionToken {
        self.registerCustomProvider(provider, collection, None)
            .token
            .clone()
    }
    pub fn isDynamicModule(&self, exported: &ModuleDefinition) -> bool {
        matches!(exported, ModuleDefinition::Dynamic(_))
    }
    pub fn addCustomClass(&self, provider: &ProviderRegistration, collection: HostCollection) {
        assert!(self.isCustomClass(provider));
        self.register(provider, collection);
    }
    pub fn addCustomValue(&self, provider: &ProviderRegistration, collection: HostCollection) {
        assert!(self.isCustomValue(provider));
        self.registerCustomProvider(provider, collection, None);
    }
    pub fn addCustomFactory(&self, provider: &ProviderRegistration, collection: HostCollection) {
        assert!(self.isCustomFactory(provider));
        self.register(provider, collection);
    }
    pub fn addCustomUseExisting(
        &self,
        provider: &ProviderRegistration,
        collection: HostCollection,
    ) {
        assert!(self.isCustomUseExisting(provider));
        self.register(provider, collection);
    }
    pub fn validateExportedProvider(
        &self,
        token: &InjectionToken,
    ) -> Result<InjectionToken, UnknownExportException> {
        if self.hasProvider(token)
            || self
                .imports()
                .iter()
                .any(|module| module.metatype() == token)
        {
            Ok(token.clone())
        } else {
            let name = match token {
                InjectionToken::String(name) => name.clone(),
                _ => format!("{token:?}"),
            };
            Err(UnknownExportException::new(&name, self.name()))
        }
    }
    fn addExportedUnit(&self, token: &InjectionToken) -> Result<(), UnknownExportException> {
        let _edit = self.require_edit();
        let token = self.validateExportedProvider(token)?;
        let mut exports = self.exports.write().unwrap();
        if !exports.contains(&token) {
            exports.push(token);
            advance_provider_graph_revision();
        }
        Ok(())
    }
    pub fn addExportedProviderOrModule<'a>(
        &self,
        exported: impl Into<ExportedUnit<'a>>,
    ) -> Result<(), UnknownExportException> {
        match exported.into() {
            ExportedUnit::Token(token) => self.addExportedUnit(token),
            ExportedUnit::Provider(provider) => self.addCustomExportedProvider(provider),
            ExportedUnit::Module(definition) => match definition {
                ModuleDefinition::Static(metadata) | ModuleDefinition::Dynamic(metadata) => {
                    self.addExportedUnit(&metadata.module.registration.token)
                }
                // Forward imports are resolved during scanning. An unresolved
                // descriptor is not a concrete upstream export unit.
                ModuleDefinition::Forward(_) => Err(UnknownExportException::new(
                    "unresolved forward reference",
                    self.name(),
                )),
            },
        }
    }
    pub fn addCustomExportedProvider(
        &self,
        provider: &ProviderRegistration,
    ) -> Result<(), UnknownExportException> {
        self.addExportedUnit(&provider.token)
    }
    pub fn addController(&self, controller: ProviderRegistration) {
        let _edit = self.require_edit();
        self.register(&controller, HostCollection::Controllers);
        self.assignControllerUniqueId(&controller.token);
    }
    pub fn assignControllerUniqueId(&self, controller: &InjectionToken) {
        let _edit = self.require_edit();
        self.controllerIds
            .write()
            .unwrap()
            .insert(controller.clone(), UuidFactory::random_id());
    }
    pub fn controller_id(&self, controller: &InjectionToken) -> Option<String> {
        self.controllerIds.read().unwrap().get(controller).cloned()
    }
    pub fn removeImport(&self, moduleRef: &Arc<Module>) {
        let _edit = self.require_edit();
        let target = Arc::downgrade(moduleRef);
        let mut imports = self.imports.write().unwrap();
        let old_len = imports.len();
        imports.retain(|item| !Weak::ptr_eq(item, &target));
        if imports.len() != old_len {
            advance_provider_graph_revision();
        }
    }
    /// Replace an import during a bootstrap module override, retaining the
    /// original precedence and avoiding duplicate edges.
    pub(crate) fn replaceImport(&self, old: &Arc<Module>, new: &Arc<Module>) {
        let _edit = self.require_edit();
        ModuleGraphBinding::connect(&self.graph_binding, &new.graph_binding)
            .expect("replacement module belongs to another graph");
        let old = Arc::downgrade(old);
        let new = Arc::downgrade(new);
        let mut imports = self.imports.write().unwrap();
        for import in imports.iter_mut() {
            if Weak::ptr_eq(import, &old) {
                *import = new.clone();
            }
        }
        let mut seen = HashSet::new();
        imports.retain(|import| import.strong_count() > 0 && seen.insert(import.as_ptr()));
        advance_provider_graph_revision();
    }
    pub fn getWrapper(
        &self,
        token: &InjectionToken,
        collection: HostCollection,
    ) -> Option<Arc<InstanceWrapper>> {
        self.collection(collection).read().unwrap().get(token)
    }
    pub fn addImport(&self, moduleRef: Arc<Module>) {
        self.tryAddImport(moduleRef)
            .expect("module import edit rejected");
    }
    pub fn tryAddImport(&self, moduleRef: Arc<Module>) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        ModuleGraphBinding::connect(&self.graph_binding, &moduleRef.graph_binding)?;
        let mut imports = self.imports.write().unwrap();
        imports.retain(|w| w.strong_count() > 0);
        let weak = Arc::downgrade(&moduleRef);
        if !imports.iter().any(|item| Weak::ptr_eq(item, &weak)) {
            imports.push(weak);
            advance_provider_graph_revision();
        }
        Ok(())
    }
    pub fn replace(
        &self,
        toReplace: &InjectionToken,
        provider: impl Into<ProviderOverride>,
        isProvider: bool,
    ) -> bool {
        let _edit = self.require_edit();
        let collection = if isProvider {
            HostCollection::Providers
        } else {
            HostCollection::Injectables
        };
        let wrapper = self.collection(collection).read().unwrap().get(toReplace);
        if let Some(wrapper) = wrapper {
            wrapper.mergeWith(provider);
            if isProvider {
                advance_provider_graph_revision();
            }
            true
        } else {
            false
        }
    }
    pub fn hasProvider(&self, token: &InjectionToken) -> bool {
        self.getProviderByKey(token).is_some()
    }
    pub fn hasInjectable(&self, token: &InjectionToken) -> bool {
        self.injectables.read().unwrap().get(token).is_some()
    }
    pub fn getProviderByKey(&self, token: &InjectionToken) -> Option<Arc<InstanceWrapper>> {
        self.providers.read().unwrap().get(token)
    }
    pub fn getProviderById(&self, id: &str) -> Option<Arc<InstanceWrapper>> {
        self.providers.read().unwrap().by_id(id)
    }
    pub fn getControllerById(&self, id: &str) -> Option<Arc<InstanceWrapper>> {
        self.controllers.read().unwrap().by_id(id)
    }
    pub fn getInjectableById(&self, id: &str) -> Option<Arc<InstanceWrapper>> {
        self.injectables.read().unwrap().by_id(id)
    }
    pub fn getMiddlewareById(&self, id: &str) -> Option<Arc<InstanceWrapper>> {
        self.middlewares().into_iter().find(|(_, wrapper)| wrapper.id() == id).map(|(_, wrapper)| wrapper)
    }
    pub fn getNonAliasProviders(&self) -> WrapperCollection {
        self.providers()
            .into_iter()
            .filter(|(_, w)| !w.isAlias())
            .collect()
    }
    fn isEntryProvider(&self, provider: &ProviderRegistration) -> bool {
        provider.entry
    }
    fn generateUuid(name: &str) -> String {
        if name.is_empty() {
            UuidFactory::random_id()
        } else {
            UuidFactory::get(&format!("M__{name}"))
        }
    }
    fn isTransientProvider(&self, provider: &ProviderRegistration) -> bool {
        provider.scope == Scope::TRANSIENT
    }
    fn isRequestScopeProvider(&self, provider: &ProviderRegistration) -> bool {
        provider.scope == Scope::REQUEST
    }
    pub fn detach_all(&self) {
        let _edit = self.require_edit();
        let mut seen = HashSet::new();
        for (_, wrapper) in self
            .providers()
            .into_iter()
            .chain(self.controllers())
            .chain(self.injectables())
            .chain(self.middlewares())
        {
            let address = Arc::as_ptr(&wrapper) as usize;
            if seen.insert(address) {
                wrapper.detachFromDependencies();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_module_provider_returns_runtime_exception() {
        struct Root;
        let module = Module::new::<Root>("Root");
        let old = std::mem::take(&mut *module.providers.write().unwrap());
        drop(old);
        assert!(module.instance().is_err());
        assert!(!module.isInstantiated());
    }
}

#[cfg(test)]
#[test]
fn transient_provider_classifier_excludes_request_and_default() {
    let module = Module::new::<()>("Example");
    for scope in [Scope::REQUEST, Scope::DEFAULT, Scope::TRANSIENT] {
        let provider = ProviderRegistration::class::<()>("Example", scope, None);
        assert_eq!(
            module.isTransientProvider(&provider),
            scope == Scope::TRANSIENT
        );
    }
}
