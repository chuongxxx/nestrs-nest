use super::{
    constants::STATIC_CONTEXT,
    container::NestContainer,
    instance_wrapper::*,
    module::{HostCollection, Module},
    settlement_signal::{SettlementSignal, SettlementSignalRef},
};
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
};
pub type InjectorDependency = InjectionToken;
pub type ResolveFuture<'a> = Pin<Box<dyn Future<Output = Result<Instance, String>> + Send + 'a>>;
#[derive(Clone)]
pub struct ResolutionContext {
    pub contextId: ContextId,
    pub inquirer: Option<Arc<InstanceWrapper>>,
    pub effectiveInquirerId: Option<String>,
}
#[derive(Clone)]
pub struct PropertyDependency {
    pub key: String,
    pub name: InjectionToken,
    pub isOptional: bool,
    pub instance: Option<Instance>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InjectorDependencyContext {
    pub key: Option<String>,
    pub name: Option<InjectionToken>,
    pub index: Option<usize>,
    pub dependencies: Vec<InjectionToken>,
}
/// Preserve dependency diagnostics internally without changing the public
/// string-error DI API. Graph inspection consumes this before formatting.
#[derive(Debug)]
pub(crate) enum DependencyPreparationError {
    UnknownDependencies(Box<crate::errors::exceptions::UnknownDependenciesException>),
    Other(String),
}
impl From<String> for DependencyPreparationError {
    fn from(error: String) -> Self {
        Self::Other(error)
    }
}
impl From<&str> for DependencyPreparationError {
    fn from(error: &str) -> Self {
        Self::Other(error.to_owned())
    }
}
impl std::fmt::Display for DependencyPreparationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownDependencies(error) => std::fmt::Display::fmt(error, f),
            Self::Other(error) => f.write_str(error),
        }
    }
}
impl DependencyPreparationError {
    pub(crate) fn graph_cause(
        &self,
    ) -> crate::inspector::interfaces::serialized_graph_metadata_interface::GraphCause {
        use crate::inspector::interfaces::serialized_graph_metadata_interface::GraphCause;
        match self {
            Self::UnknownDependencies(error) => GraphCause::UnknownDependenciesStructured {
                context: error.context.clone(),
                moduleId: error.moduleRef.clone(),
                nodeId: error.metadata.clone(),
            },
            Self::Other(error) => GraphCause::Unknown {
                error: error.clone(),
            },
        }
    }
}
type SafeInstanceDecorator = Arc<dyn Fn(Instance) -> Instance + Send + Sync>;
#[derive(Clone)]
pub struct Injector {
    container: Arc<NestContainer>,
    instanceDecorator: Option<SafeInstanceDecorator>,
    contextDeferred: Arc<ContextDeferredRegistry>,
    imported_cache: Arc<Mutex<ImportedLookupCache>>,
    warned_classes: Arc<Mutex<std::collections::HashSet<std::any::TypeId>>>,
}
type Link = (Arc<Module>, Arc<InstanceWrapper>);
#[derive(Default)]
struct ImportedLookupCache {
    revision: u64,
    entries: HashMap<(usize, InjectionToken), ImportedLookup>,
}
struct ImportedLookup {
    root: Weak<Module>,
    module: Weak<Module>,
    wrapper: Weak<InstanceWrapper>,
}
impl ImportedLookupCache {
    fn refresh(&mut self, revision: u64) {
        if self.revision != revision {
            self.entries.clear();
            self.revision = revision;
        }
    }
}

pub type ResolvedProperty = (PropertySetter, Option<Instance>);
/// Replayable, weak dependency edge attached to a successfully constructed host.
/// This is public only because InstancePerContext is a public native contract.
#[doc(hidden)]
#[derive(Clone)]
pub struct DeferredLoad {
    module: Weak<Module>,
    wrapper: Weak<InstanceWrapper>,
    request: Weak<ContextInner>,
    request_id: u64,
    inquirer: Option<Weak<InstanceWrapper>>,
    target: ForwardHost,
    state: Arc<DeferredState>,
    // A normal dependency is already constructed. If it was later removed,
    // don't resurrect it merely to traverse its previously deferred subtree.
    forward: bool,
    order: (Option<usize>, Option<String>),
}
struct DeferredEdges {
    edges: Mutex<Vec<DeferredLoad>>,
    owner: Arc<DeferredState>,
}
impl DeferredEdges {
    fn new(owner: Arc<DeferredState>) -> Self {
        Self {
            edges: Mutex::new(Vec::new()),
            owner,
        }
    }
    fn push(&self, edge: DeferredLoad) {
        self.edges.lock().unwrap().push(edge);
    }
    fn own_transient(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        edge: &DeferredLoad,
    ) -> Result<(), String> {
        if wrapper.isTransient() {
            self.owner.own(GenerationBinding {
                wrapper: Arc::downgrade(wrapper),
                host: edge.target.clone(),
                state: Arc::downgrade(&edge.state),
            })?;
        }
        Ok(())
    }
}
/// Failure and reverse edges belong to an exact host generation. Reverse
/// edges are weak; they do not keep any provider or request alive.
#[doc(hidden)]
#[derive(Default)]
pub struct DeferredState {
    inner: Mutex<DeferredStateInner>,
}
#[derive(Default)]
struct DeferredStateInner {
    failure: Option<String>,
    dependents: Vec<GenerationBinding>,
    owned_transients: Vec<GenerationBinding>,
}
#[derive(Clone)]
struct GenerationBinding {
    wrapper: Weak<InstanceWrapper>,
    host: ForwardHost,
    state: Weak<DeferredState>,
}
impl GenerationBinding {
    fn evict(&self) {
        if let Some(wrapper) = self.wrapper.upgrade()
            && let Some(context) = self.host.context()
            && let Some(host) = self.host.live_host(&wrapper)
        {
            wrapper.remove_slot_if_same(&context, self.host.inquirer_id(), &host);
        }
    }
}
impl DeferredState {
    pub(crate) fn failure(&self) -> Option<String> {
        self.inner.lock().unwrap().failure.clone()
    }
    fn link(&self, dependent: &GenerationBinding) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(error) = &inner.failure {
            return Err(error.clone());
        }
        inner
            .dependents
            .retain(|link| link.state.strong_count() != 0);
        if !inner
            .dependents
            .iter()
            .any(|link| link.state.ptr_eq(&dependent.state))
        {
            inner.dependents.push(dependent.clone());
        }
        Ok(())
    }
    // The lifetime of a transient slot is tied to its cached consumer's
    // generation. Register before polling it, including on cancellation.
    fn own(&self, child: GenerationBinding) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(error) = &inner.failure {
            return Err(error.clone());
        }
        inner
            .owned_transients
            .retain(|link| link.state.strong_count() != 0);
        if !inner
            .owned_transients
            .iter()
            .any(|link| link.state.ptr_eq(&child.state))
        {
            inner.owned_transients.push(child);
        }
        Ok(())
    }
    fn invalidate(binding: &GenerationBinding, error: &str) {
        let mut pending = vec![binding.clone()];
        let mut failed = Vec::new();
        while let Some(binding) = pending.pop() {
            let Some(state) = binding.state.upgrade() else {
                continue;
            };
            let edges = {
                let mut inner = state.inner.lock().unwrap();
                if inner.failure.is_some() {
                    continue;
                }
                inner.failure = Some(error.to_owned());
                let mut edges = std::mem::take(&mut inner.dependents);
                edges.append(&mut inner.owned_transients);
                edges
            };
            failed.push(binding);
            pending.extend(edges);
        }
        // Mark the entire affected generation graph first. Evict owned
        // transient slots before cached consumers become available for retry.
        // Never hold a state mutex while acquiring a cache lock.
        failed.sort_by_key(|binding| !binding.wrapper.upgrade().is_some_and(|w| w.isTransient()));
        for binding in failed {
            binding.evict();
        }
    }
}

// Context-wide barrier: each Injector (and its clones) owns only its
// scheduled deferred traversals. The registry never retains a context.
#[derive(Default)]
struct ContextDeferredRegistry {
    entries: Mutex<HashMap<usize, ContextDeferredEntry>>,
}
struct ContextDeferredEntry {
    context: Weak<ContextInner>,
    signals: Vec<Arc<SettlementSignal>>,
    first_failure: Option<String>,
}
impl ContextDeferredRegistry {
    fn key(context: &ContextId) -> usize {
        Arc::as_ptr(&context.inner) as usize
    }
    fn register(self: &Arc<Self>, context: &ContextId) -> ContextDeferredGuard {
        let key = Self::key(context);
        let signal = Arc::new(SettlementSignal::new());
        let mut entries = self.entries.lock().unwrap();
        entries.retain(|_, entry| entry.context.strong_count() != 0);
        entries
            .entry(key)
            .or_insert_with(|| ContextDeferredEntry {
                context: Arc::downgrade(&context.inner),
                signals: Vec::new(),
                first_failure: None,
            })
            .signals
            .push(signal.clone());
        ContextDeferredGuard {
            registry: self.clone(),
            key,
            signal,
            finished: false,
        }
    }
    fn settle(&self, key: usize, signal: &Arc<SettlementSignal>, result: &Result<(), String>) {
        {
            let mut entries = self.entries.lock().unwrap();
            if let Some(entry) = entries.get_mut(&key) {
                if let Err(error) = result
                    && entry.first_failure.is_none()
                {
                    entry.first_failure = Some(error.clone());
                }
                entry.signals.retain(|item| !Arc::ptr_eq(item, signal));
                if entry.signals.is_empty() && entry.first_failure.is_none() {
                    entries.remove(&key);
                }
            }
        }
        // Waking application tasks can reenter the registry. Never do it
        // with the registry mutex held.
        match result {
            Ok(()) => signal.complete(),
            Err(error) => signal.error(error.as_str()),
        }
    }
    fn snapshot(&self, context: &ContextId) -> Result<Vec<Arc<SettlementSignal>>, String> {
        let mut entries = self.entries.lock().unwrap();
        entries.retain(|_, entry| entry.context.strong_count() != 0);
        match entries.get(&Self::key(context)) {
            Some(entry) => match &entry.first_failure {
                Some(error) => Err(error.clone()),
                None => Ok(entry.signals.clone()),
            },
            None => Ok(Vec::new()),
        }
    }
}
struct ContextDeferredGuard {
    registry: Arc<ContextDeferredRegistry>,
    key: usize,
    signal: Arc<SettlementSignal>,
    finished: bool,
}
impl ContextDeferredGuard {
    fn finish(mut self, result: &Result<(), String>) {
        self.finished = true;
        self.registry.settle(self.key, &self.signal, result);
    }
}
impl Drop for ContextDeferredGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.registry.settle(
                self.key,
                &self.signal,
                &Err("deferred traversal cancelled".into()),
            );
        }
    }
}
// On cancellation or unwinding, notify every waiter. Never hold the host mutex across await.
struct PendingLoad {
    host: InstanceHost,
    signal: Arc<SettlementSignal>,
    completed: bool,
    durable: Option<GenerationBinding>,
}
impl PendingLoad {
    fn finish(
        mut self,
        wrapper: &InstanceWrapper,
        context: &ContextId,
        inquirer_id: Option<&str>,
        mut result: Result<Instance, String>,
        mut edges: Vec<DeferredLoad>,
    ) -> Result<Instance, String> {
        edges.sort_by(|a, b| a.order.cmp(&b.order));
        if let Some(binding) = &self.durable
            && result.is_ok()
        {
            for edge in &edges {
                if let Err(error) = edge.state.link(binding) {
                    result = Err(error);
                    break;
                }
            }
            if let Some(error) = binding.state.upgrade().and_then(|s| s.failure()) {
                result = Err(error);
            }
        }
        let previous = {
            let mut h = self.host.lock().unwrap();
            // A cache replacement cannot interleave between the identity
            // check and publication. No user destructor or wake under locks.
            let mut previous = None;
            if let Ok(value) = &result {
                let state = h.deferredState.clone();
                let published = wrapper.with_current_slot(context, inquirer_id, &self.host, || {
                    // Linearize publication against a concurrent generation
                    // failure as well as removal/replacement of the slot.
                    let generation = state.inner.lock().unwrap();
                    if let Some(error) = &generation.failure {
                        return Err(error.clone());
                    }
                    h.isPending = false;
                    h.isResolved = true;
                    h.isConstructorCalled = true;
                    h.deferredLoads = std::mem::take(&mut edges);
                    previous = h.instance.replace(value.clone());
                    Ok(())
                });
                match published {
                    Some(Ok(())) => {}
                    Some(Err(error)) => result = Err(error),
                    None => {
                        result = Err(if wrapper.isDetached() {
                            "provider was detached during construction".into()
                        } else {
                            "provider instance host was invalidated during construction".into()
                        })
                    }
                }
            }
            if result.is_err() {
                h.isPending = false;
                h.isResolved = false;
                h.isConstructorCalled = false;
                h.deferredLoads.clear();
                previous = h.instance.take();
            }
            previous
        };
        if let Some(binding) = &self.durable
            && let Err(error) = &result
        {
            DeferredState::invalidate(binding, error);
        }
        match &result {
            Ok(_) => self.signal.complete(),
            Err(e) => self.signal.error(e.as_str()),
        }
        self.completed = true;
        drop(previous);
        result
    }
}
impl Drop for PendingLoad {
    fn drop(&mut self) {
        if !self.completed {
            let mut h = self.host.lock().unwrap();
            h.isPending = false;
            h.isResolved = false;
            h.isConstructorCalled = false;
            h.deferredLoads.clear();
            let previous = h.instance.take();
            drop(h);
            if let Some(binding) = &self.durable {
                DeferredState::invalidate(binding, "provider construction cancelled");
            }
            self.signal.error("provider construction cancelled");
            drop(previous);
        }
    }
}
// ModuleRef#create and lazy-module removal can detach an inquirer while
// sibling constructors are in flight. Recheck on unwind/cancellation as well
// as normal completion; evict only this transient generation.
struct DetachedInquirerCleanup<'a> {
    wrapper: &'a Arc<InstanceWrapper>,
    inquirer: Option<Arc<InstanceWrapper>>,
    context: &'a ContextId,
    inquirer_id: Option<String>,
    host: InstanceHost,
}
impl DetachedInquirerCleanup<'_> {
    fn is_detached(&self) -> bool {
        self.inquirer.as_ref().is_some_and(|w| w.isDetached())
    }
}
impl Drop for DetachedInquirerCleanup<'_> {
    fn drop(&mut self) {
        if self.is_detached() && self.wrapper.isTransient() {
            let state = self.host.lock().unwrap().deferredState.clone();
            DeferredState::invalidate(
                &GenerationBinding {
                    wrapper: Arc::downgrade(self.wrapper),
                    host: ForwardHost::new(self.context, self.inquirer_id.clone(), &self.host),
                    state: Arc::downgrade(&state),
                },
                "provider inquirer was detached",
            );
        }
    }
}
impl Injector {
    pub fn new(container: Arc<NestContainer>) -> Self {
        let instanceDecorator =
            container
                .contextOptions()
                .instanceDecorator
                .clone()
                .map(|decorator| {
                    let safe = crate::helpers::safe_instance_decorator::makeSafeInstanceDecorator(
                        move |original: Instance| {
                            let original_type = original.as_ref().type_id();
                            let decorated = decorator(original)?;
                            if decorated.as_ref().type_id() != original_type {
                                return Err(
                                    "instanceDecorator returned an incompatible concrete type"
                                        .into(),
                                );
                            }
                            Ok(decorated)
                        },
                    );
                    Arc::new(safe) as SafeInstanceDecorator
                });
        Self {
            container,
            instanceDecorator,
            contextDeferred: Arc::new(ContextDeferredRegistry::default()),
            imported_cache: Arc::new(Mutex::new(ImportedLookupCache::default())),
            warned_classes: Default::default(),
        }
    }
    fn getNowTimestamp() -> std::time::Instant {
        std::time::Instant::now()
    }
    pub fn container(&self) -> &Arc<NestContainer> {
        &self.container
    }
    fn propertyPrototype(wrapper: &InstanceWrapper) -> Option<PrototypeFactory> {
        let Some(Metatype::Class { prototype: Some(factory), .. }) = wrapper.metatype() else {
            return None;
        };
        matches!(wrapper.native_metadata_value("nest:property_prototype", None),
            Some(nest_common::MetadataValue::Bool(true))).then_some(factory)
    }
    fn prototypePlan(&self, wrapper: &InstanceWrapper) -> Option<&super::container::PrototypePlan> {
        let plans = &self.container.contextOptions().prototypes;
        if plans.is_empty() || wrapper.isNotMetatype() { return None; }
        plans.get(&wrapper.class_ref()?)
    }
    pub fn loadPrototype(&self, wrapper: &Arc<InstanceWrapper>) {
        // A second bootstrap/prototype pass must not replace a pending host
        // (its owner and waiters still hold that host) or a resolved value.
        let host = wrapper.host_for_load(&STATIC_CONTEXT, None);
        {
            let slot = host.lock().unwrap();
            if slot.isResolved || slot.isPending || slot.instance.is_some() {
                return;
            }
        }
        let prototype = self.prototypePlan(wrapper).map(|plan| (plan.allocate)())
            .or_else(|| wrapper.createPrototype(&STATIC_CONTEXT));
        if let Some(instance) = prototype {
            let mut slot = host.lock().unwrap();
            if !slot.isResolved && !slot.isPending && slot.instance.is_none() {
                slot.instance = Some(instance);
            }
            // Losing candidate drops after the lock is released.
        }
    }
    /// Resolve the constructor selected by constructor_from during provider
    /// registration. Nested providers release the stack even on unwind.
    pub fn getConstructorOwner<P: crate::interfaces::module_definition_interface::NativeInjectable>()
        -> NativeConstructor
    {
        use std::{any::TypeId, cell::RefCell};
        thread_local! {
            static OWNERS: RefCell<Vec<TypeId>> = const { RefCell::new(Vec::new()) };
        }
        struct Pop;
        impl Drop for Pop {
            fn drop(&mut self) { OWNERS.with(|stack| { stack.borrow_mut().pop(); }); }
        }
        let fail = |reason: &'static str| NativeConstructor::sync(Vec::new(), move |_| {
            Err(format!("{reason}: {}", std::any::type_name::<P>()))
        });
        if OWNERS.with(|stack| stack.borrow().contains(&TypeId::of::<P>())) {
            return fail("circular constructor_from");
        }
        OWNERS.with(|stack| stack.borrow_mut().push(TypeId::of::<P>()));
        let _pop = Pop;
        P::provider().constructor.unwrap_or_else(|| fail("missing inherited constructor"))
    }
    pub fn getClassDependencies(&self, wrapper: &InstanceWrapper) -> Vec<DependencySpec> {
        let dependencies = wrapper.native_constructor().map(|c| c.dependencies).unwrap_or_default();
        if dependencies.is_empty() {
            self.warnOnMissingDecoratorMetadata(wrapper);
        }
        dependencies
    }
    fn warnOnMissingDecoratorMetadata(&self, wrapper: &InstanceWrapper) {
        let Some(nest_common::MetadataValue::Number(index)) =
            wrapper.native_metadata_value("nest:missing_constructor_param", None)
        else { return };
        let Some(class) = wrapper.class_ref() else { return };
        if !self.warned_classes.lock().unwrap().insert(class) { return; }
        nest_common::Logger::new("Injector").warn(format!(
            "Missing injection metadata for {}::new parameter {index}. Add #[Inject] to the constructor. DI is using Default.",
            wrapper.name
        ));
    }
    pub fn getFactoryProviderDependencies(&self, wrapper: &InstanceWrapper) -> Vec<DependencySpec> {
        wrapper
            .native_constructor()
            .map(|c| c.dependencies)
            .unwrap_or_else(|| {
                wrapper
                    .inject()
                    .unwrap_or_default()
                    .into_iter()
                    .map(DependencySpec::required)
                    .collect()
            })
    }
    pub fn reflectConstructorParams(&self, wrapper: &InstanceWrapper) -> Vec<InjectionToken> {
        self.getClassDependencies(wrapper).into_iter().map(|d| d.token).collect()
    }
    pub fn reflectSelfParams(&self, wrapper: &InstanceWrapper) -> Vec<(usize, InjectionToken)> {
        self.getClassDependencies(wrapper).into_iter().enumerate()
            .filter_map(|(index, dependency)| dependency.self_declared.then_some((index, dependency.token)))
            .collect()
    }
    pub fn reflectOptionalParams(&self, wrapper: &InstanceWrapper) -> Vec<usize> {
        self.getClassDependencies(wrapper)
            .iter()
            .enumerate()
            .filter_map(|(i, d)| d.optional.then_some(i))
            .collect()
    }
    pub fn reflectProperties(&self, wrapper: &InstanceWrapper) -> Vec<PropertyDependencySpec> {
        wrapper
            .native_constructor()
            .map(|c| c.properties)
            .unwrap_or_default()
    }
    fn dependencies(&self, wrapper: &InstanceWrapper) -> Vec<DependencySpec> {
        if wrapper.isFactory() {
            self.getFactoryProviderDependencies(wrapper)
        } else {
            self.getClassDependencies(wrapper)
        }
    }
    pub(crate) async fn installMocks(
        &self,
        mocker: &(dyn Fn(&InjectionToken) -> Option<Instance> + Send + Sync),
    ) -> Result<(), String> {
        let core = self
            .container
            .getInternalCoreModuleRef()
            .ok_or("missing internal module for test mocks")?;
        let mut attempted = HashSet::new();
        for module in self.container.getModules().values() {
            for (_, wrapper) in module
                .providers()
                .into_iter()
                .chain(module.injectables())
                .chain(module.controllers())
            {
                let dependencies = self.dependencies(&wrapper).into_iter().chain(
                    self.reflectProperties(&wrapper)
                        .into_iter()
                        .map(|prop| prop.dependency),
                );
                for dependency in dependencies {
                    let token = dependency.token;
                    if Self::isInquirerToken(&token)
                        || self.tryLookupComponent(&module, &token)?.is_some()
                        || !attempted.insert(token.clone())
                    {
                        continue;
                    }
                    if let Some(value) = crate::helpers::rethrow::invoke_callback(|| {
                        std::future::ready(mocker(&token))
                    })
                    .await?
                    {
                        let registration = super::module::ProviderRegistration::custom(
                            token.clone(),
                            format!("{token:?}"),
                            Provider::Value(value),
                        );
                        core.addProvider(registration.clone());
                        core.addCustomExportedProvider(&registration)
                            .map_err(|error| error.to_string())?;
                    }
                }
            }
        }
        Ok(())
    }
    pub fn resolveParamToken(&self, dependency: &DependencySpec) -> InjectionToken {
        dependency.token.clone()
    }
    pub fn lookupComponent(&self, module: &Arc<Module>, token: &InjectionToken) -> Option<Link> {
        self.tryLookupComponent(module, token).ok().flatten()
    }
    pub fn tryLookupComponent(
        &self,
        module: &Arc<Module>,
        token: &InjectionToken,
    ) -> Result<Option<Link>, String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        Self::printLookingForProviderLog(token, module);
        if let Some(wrapper) = module.getProviderByKey(token).filter(|w| !w.isDetached()) {
            Self::printFoundInModuleLog(token, module);
            return Ok(Some((module.clone(), wrapper)));
        }
        Ok(self.lookup_parent_modules(module, token))
    }
    pub fn lookupComponentInParentModules(
        &self,
        module: &Arc<Module>,
        token: &InjectionToken,
    ) -> Option<Link> {
        self.tryLookupComponentInParentModules(module, token)
            .ok()
            .flatten()
    }
    pub fn tryLookupComponentInParentModules(
        &self,
        module: &Arc<Module>,
        token: &InjectionToken,
    ) -> Result<Option<Link>, String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        Ok(self.lookup_parent_modules(module, token))
    }
    fn lookup_parent_modules(&self, module: &Arc<Module>, token: &InjectionToken) -> Option<Link> {
        let revision = Module::provider_graph_revision();
        let key = (Arc::as_ptr(module) as usize, token.clone());
        // No application callback or module registry lock under cache mutex.
        // Clone weak references under the lock, upgrade after releasing it.
        let cached = {
            let mut cache = self.imported_cache.lock().unwrap();
            cache.refresh(revision);
            cache.entries.get(&key).map(|entry| {
                (
                    entry.root.clone(),
                    entry.module.clone(),
                    entry.wrapper.clone(),
                )
            })
        };
        if let Some((root, owner, wrapper)) = cached
            && root
                .upgrade()
                .is_some_and(|root| Arc::ptr_eq(&root, module))
            && let Some(owner) = owner.upgrade()
            && let Some(wrapper) = wrapper.upgrade()
            && !wrapper.isDetached()
            && Module::provider_graph_revision() == revision
        {
            Self::printFoundInModuleLog(token, &owner);
            return Some((owner, wrapper));
        }
        let found = Self::lookupComponentInImports(module, token, &mut HashSet::new(), false);
        if let Some((owner, wrapper)) = &found
            && !wrapper.isDetached()
            && Module::provider_graph_revision() == revision
        {
            let mut cache = self.imported_cache.lock().unwrap();
            // Do not overwrite a cache already refreshed by a newer reader.
            if cache.revision == revision {
                cache.entries.insert(
                    key,
                    ImportedLookup {
                        root: Arc::downgrade(module),
                        module: Arc::downgrade(owner),
                        wrapper: Arc::downgrade(wrapper),
                    },
                );
            }
        }
        found
    }
    pub fn lookupComponentInImports(
        module: &Arc<Module>,
        token: &InjectionToken,
        visited: &mut HashSet<String>,
        traversing: bool,
    ) -> Option<Link> {
        let _graph = module.tryGraphRead().ok()?;
        Self::lookupComponentInImportsSync(module, token, visited, traversing)
    }
    /// Native synchronous DFS over the ordered import graph. Each module is
    /// visited by id, not by its compiler token (which may be absent or shared
    /// by detached descriptors). Check the first export before descending.
    fn lookupComponentInImportsSync(
        module: &Arc<Module>,
        token: &InjectionToken,
        visited: &mut HashSet<String>,
        traversing: bool,
    ) -> Option<Link> {
        struct Frame {
            imports: std::vec::IntoIter<Arc<Module>>,
            exports: Option<Vec<InjectionToken>>,
        }
        impl Frame {
            fn new(module: &Module, traversing: bool) -> Self {
                Self {
                    imports: module.imports().into_iter(),
                    exports: traversing.then(|| module.exports()),
                }
            }
        }
        let mut stack = vec![Frame::new(module, traversing)];
        while let Some(frame) = stack.last_mut() {
            let Some(imported) = frame.imports.next() else {
                stack.pop();
                continue;
            };
            if frame
                .exports
                .as_ref()
                .is_some_and(|exports| !exports.contains(imported.metatype()))
                || !visited.insert(imported.id().to_owned())
            {
                continue;
            }
            Self::printLookingForProviderLog(token, &imported);
            if imported.exports().contains(token)
                && let Some(w) = imported.getProviderByKey(token)
                && !w.isDetached()
            {
                Self::printFoundInModuleLog(token, &imported);
                return Some((imported, w));
            }
            stack.push(Frame::new(&imported, true));
        }
        None
    }
    /// Metadata lookup preserves the original alias if its chain is incomplete
    /// or cyclic. Instance loading must instead report the invalid chain.
    pub fn getAliasedWrapper(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
    ) -> Result<Link, String> {
        self.follow_alias(module, wrapper, false)
    }
    pub(crate) fn require_alias_target(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
    ) -> Result<Link, String> {
        self.follow_alias(module, wrapper, true)
    }
    fn follow_alias(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
        strict: bool,
    ) -> Result<Link, String> {
        let unresolved = |reason: String| {
            if strict {
                Err(reason)
            } else {
                Ok((module.clone(), wrapper.clone()))
            }
        };
        let mut current = (module.clone(), wrapper.clone());
        let mut visited = HashSet::new();
        while current.1.isAlias() {
            if !visited.insert(Arc::as_ptr(&current.1) as usize) {
                return unresolved("cyclic useExisting alias".into());
            }
            let Some(token) = current.1.inject().and_then(|v| v.into_iter().next()) else {
                return unresolved("alias has no target".into());
            };
            let Some(next) = self.tryLookupComponent(&current.0, &token)? else {
                return unresolved(format!("unknown alias target {token:?}"));
            };
            if !Arc::ptr_eq(&current.0, &next.0) {
                current.1.recordCtorMetadata(0, next.1.clone());
            }
            current = next;
        }
        Ok(current)
    }
    fn lookup(
        &self,
        module: &Arc<Module>,
        wrapper: &InstanceWrapper,
        spec: &DependencySpec,
        index: Option<usize>,
        property: Option<&str>,
    ) -> Result<Option<Link>, DependencyPreparationError> {
        if Self::isInquirerToken(&spec.token) {
            return Ok(None);
        }
        match self.tryLookupComponent(module, &spec.token)? {
            Some(link)
                if spec.isForwardRef()
                    || (spec.token != wrapper.token && !std::ptr::eq(link.1.as_ref(), wrapper)) =>
            {
                Ok(Some(link))
            }
            _ if spec.optional => Ok(None),
            _ => Err(DependencyPreparationError::UnknownDependencies(Box::new(
                crate::errors::exceptions::UnknownDependenciesException::new(
                    &wrapper.name,
                    InjectorDependencyContext {
                        key: property.map(str::to_owned),
                        name: Some(spec.token.clone()),
                        index,
                        dependencies: self
                            .dependencies(wrapper)
                            .into_iter()
                            .map(|d| d.token)
                            .collect(),
                    },
                    Some(module),
                    Some(wrapper.id().into()),
                ),
            ))),
        }
    }
    /// Discover the dependency without constructing it. An ordinary consumer
    /// records the concrete provider behind an alias; an alias itself records
    /// its immediate dependency. Cyclic/missing alias targets remain visible
    /// during metadata lookup and fail during graph validation or loading.
    pub fn resolveSingleParamWrapper(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>,
        spec: Option<&DependencySpec>, context: &InjectorDependencyContext,
    ) -> Result<Option<Link>, String> {
        let spec = spec.ok_or_else(|| crate::errors::exceptions::UndefinedDependencyException::new(
            &wrapper.name, context, Some(module)).to_string())?;
        self.resolveComponentWrapper(module, wrapper, spec, context)
    }
    pub fn resolveComponentWrapper(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
        spec: &DependencySpec,
        dependency_context: &InjectorDependencyContext,
    ) -> Result<Option<Link>, String> {
        self.resolve_component_detailed(module, wrapper, spec, dependency_context)
            .map_err(|error| error.to_string())
    }
    fn resolve_component_detailed(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
        spec: &DependencySpec,
        dependency_context: &InjectorDependencyContext,
    ) -> Result<Option<Link>, DependencyPreparationError> {
        Self::printResolvingDependenciesLog(&spec.token, wrapper, module);
        // A metadata hit is only reusable while the live registration still
        // points to the same non-alias wrapper. Do not trust a sparse metadata
        // snapshot or an alias whose target may have changed. Imported
        // lookup has its own graph-revision-validated weak cache.
        if let Some(link) =
            self.lookupPreparedLocalDependency(module, wrapper, spec, dependency_context)
        {
            return Ok(Some(link));
        }
        let link = self.lookup(
            module,
            wrapper,
            spec,
            dependency_context.index,
            dependency_context.key.as_deref(),
        )?;
        let link = link
            .map(|link| self.getDependencyWrapper(link, wrapper))
            .transpose()
            .map_err(DependencyPreparationError::Other)?;
        self.addDependencyMetadata(wrapper, link.as_ref(), dependency_context, spec.property_symbol);
        Ok(link)
    }
    fn lookupPreparedLocalDependency(
        &self,
        module: &Arc<Module>,
        wrapper: &InstanceWrapper,
        spec: &DependencySpec,
        context: &InjectorDependencyContext,
    ) -> Option<Link> {
        let cached = match (context.index, context.key.as_deref()) {
            (Some(index), _) => wrapper.ctor_metadata_at(index),
            (None, Some(key)) => wrapper.property_metadata_at(key, spec.property_symbol),
            _ => None,
        }?;
        Self::validatePreparedDependency(module, wrapper, spec, cached)
    }
    fn validatePreparedDependency(
        module: &Arc<Module>,
        wrapper: &InstanceWrapper,
        spec: &DependencySpec,
        cached: Arc<InstanceWrapper>,
    ) -> Option<Link> {
        if wrapper.isDetached() || Self::isInquirerToken(&spec.token) || cached.isAlias()
            || cached.isDetached()
            || (!spec.isForwardRef()
                && (spec.token == wrapper.token || std::ptr::eq(wrapper, cached.as_ref())))
        {
            return None;
        }
        let current = module.getProviderByKey(&spec.token)?;
        if !Arc::ptr_eq(&cached, &current) {
            return None;
        }
        Self::printLookingForProviderLog(&spec.token, module);
        Self::printFoundInModuleLog(&spec.token, module);
        Some((module.clone(), current))
    }
    fn getDependencyWrapper(&self, link: Link, wrapper: &InstanceWrapper) -> Result<Link, String> {
        if link.1.isAlias() && !wrapper.isAlias() {
            self.getAliasedWrapper(&link.0, &link.1)
        } else {
            Ok(link)
        }
    }
    fn addDependencyMetadata(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        dependency: Option<&Link>,
        context: &InjectorDependencyContext,
        symbol: Option<u64>,
    ) {
        if let Some(index) = context.index {
            if let Some((_, target)) = dependency {
                wrapper.recordCtorMetadata(index, target.clone());
            } else {
                wrapper.removeCtorMetadata(index);
            }
        } else if let Some(key) = &context.key {
            if let Some((_, target)) = dependency {
                wrapper.recordPropertiesMetadata(key.clone(), symbol, target.clone());
            } else {
                wrapper.removePropertiesMetadata(key, symbol);
            }
        }
    }
    /// Resolve metadata before any factory executes. Traverse on the heap
    /// rather than recursing down a potentially very deep import/provider graph.
    /// Enhancers and explicit deferred dependencies are separate validation
    /// roots: they affect scope, but need not be constructed before their host.
    pub fn prepare(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
    ) -> Result<(), String> {
        self.prepare_detailed(module, wrapper)
            .map_err(|error| error.to_string())
    }
    pub(crate) fn prepare_detailed(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
    ) -> Result<(), DependencyPreparationError> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        self.prepare_graph_detailed(module, wrapper, true)
    }
    fn prepare_graph(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
        reject_strong_cycles: bool,
    ) -> Result<(), String> {
        self.prepare_graph_detailed(module, wrapper, reject_strong_cycles)
            .map_err(|error| error.to_string())
    }
    fn prepare_graph_detailed(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
        reject_strong_cycles: bool,
    ) -> Result<(), DependencyPreparationError> {
        enum Visit {
            Enter(Link),
            Exit(usize, bool),
        }
        let mut roots = vec![(module.clone(), wrapper.clone())];
        let mut done = HashSet::new();
        let mut deferred = Vec::new();
        while let Some(root) = roots.pop() {
            let mut active = HashSet::new();
            let mut active_transients = 0usize;
            let mut stack = vec![Visit::Enter(root)];
            while let Some(visit) = stack.pop() {
                let (module, wrapper) = match visit {
                    Visit::Exit(key, transient) => {
                        active_transients -= usize::from(transient);
                        active.remove(&key);
                        done.insert(key);
                        continue;
                    }
                    Visit::Enter(link) => link,
                };
                let key = Arc::as_ptr(&wrapper) as usize;
                if done.contains(&key) {
                    continue;
                }
                if !active.insert(key) {
                    if !reject_strong_cycles && active_transients == 0 {
                        // Direct native loads still use the settlement graph to
                        // reject actual waits. Link every scope edge first.
                        continue;
                    }
                    return Err(
                        crate::errors::exceptions::CircularDependencyException::new(Some(
                            &wrapper.name,
                        ))
                        .to_string()
                        .into(),
                    );
                }
                let transient = wrapper.isTransient();
                active_transients += usize::from(transient);
                let mut dependencies = Vec::new();
                for (link, forward) in self.lookupSkippedProviderDependencies(&module, &wrapper)? {
                    if forward {
                        deferred.push((wrapper.clone(), link.1.clone()));
                        roots.push(link);
                    } else {
                        dependencies.push(link);
                    }
                }
                for enhancer in wrapper.getEnhancersMetadata() {
                    roots.push((self.enhancer_owner(&module, &enhancer), enhancer));
                }
                stack.push(Visit::Exit(key, transient));
                stack.extend(dependencies.into_iter().rev().map(Visit::Enter));
            }
        }
        for (owner, target) in deferred {
            Self::validate_forward_ref(&owner, &target)?;
        }
        Ok(())
    }
    fn validate_forward_ref(
        owner: &Arc<InstanceWrapper>,
        target: &Arc<InstanceWrapper>,
    ) -> Result<(), String> {
        if target.isAlias() {
            return Err("forwardRef requires a resolvable canonical alias target".into());
        }
        // A cached provider always uses its own context slot. Transient
        // descendants remain keyed by their consumer, including a cached
        // consumer: never bind the latter to an arbitrary caller's slot.
        // Factory cycles remain unsupported (no typed class placeholder).
        let mut pending = vec![(target.clone(), owner.isFactory())];
        let mut visited = HashSet::new();
        while let Some((current, saw_factory)) = pending.pop() {
            let saw_factory = saw_factory || current.isFactory();
            if Arc::ptr_eq(owner, &current) && saw_factory {
                return Err(
                    "circular forwardRef through a factory provider is not supported".into(),
                );
            }
            if !visited.insert((Arc::as_ptr(&current) as usize, saw_factory)) {
                continue;
            }
            pending.extend(
                current
                    .getCtorMetadata()
                    .into_iter()
                    .flatten()
                    .chain(
                        current
                            .getPropertiesMetadata()
                            .into_iter()
                            .map(|p| p.wrapper),
                    )
                    .map(|w| (w, saw_factory)),
            );
        }
        Ok(())
    }
    /// Link every direct edge even when a previous lookup failed. Like
    /// allSettled, preserve declaration order for the reported error.
    fn lookupSkippedProviderDependencies(
        &self, module: &Arc<Module>, wrapper: &Arc<InstanceWrapper>,
    ) -> Result<Vec<(Link, bool)>, DependencyPreparationError> {
        let mut links = Vec::new();
        let mut first_error = None;
        let mut lookup = |spec: &DependencySpec, context: InjectorDependencyContext| {
            match self.resolve_component_detailed(module, wrapper, spec, &context) {
                Ok(Some(link)) => links.push((link, spec.isForwardRef())),
                Ok(None) => {}
                Err(error) => {
                    self.addDependencyMetadata(wrapper, None, &context, spec.property_symbol);
                    first_error.get_or_insert(error);
                }
            }
        };
        for (index, spec) in self.dependencies(wrapper).iter().enumerate() {
            lookup(spec, InjectorDependencyContext { index: Some(index), ..Default::default() });
        }
        for property in self.reflectProperties(wrapper) {
            lookup(&property.dependency, InjectorDependencyContext {
                key: Some(property.key), ..Default::default()
            });
        }
        first_error.map_or(Ok(links), Err)
    }
    pub fn isInContext(wrapper: &InstanceWrapper, resolution: &ResolutionContext,
        root: Option<&InstanceWrapper>) -> bool {
        let context = &resolution.contextId;
        let caller = resolution.inquirer.as_deref();
        wrapper.isStatic(context, caller, root)
            || wrapper.isInRequestScope(context, caller)
            || wrapper.isLazyTransient(context, caller)
            || wrapper.isExplicitlyRequested(context, caller)
    }
    fn shouldSkipProviderLoading(wrapper: &InstanceWrapper, resolution: &ResolutionContext) -> bool {
        resolution.contextId == *STATIC_CONTEXT && match resolution.inquirer.as_deref() {
            None => wrapper.isTransient() || wrapper.scope() == Scope::REQUEST,
            Some(caller) => !Self::isInContext(caller, resolution, None),
        }
    }
    pub async fn loadProvider(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>,
    ) -> Result<(), String> {
        self.loadProviderWithContext(wrapper, module,
            &Self::createResolutionContext(&STATIC_CONTEXT, None, None)).await
    }
    pub async fn loadProviderWithContext(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>, resolution: &ResolutionContext,
    ) -> Result<(), String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        if resolution.inquirer.is_some() && Self::shouldSkipProviderLoading(wrapper, resolution) {
            return Ok(());
        }
        self.prepare(module, wrapper)?;
        if Self::shouldSkipProviderLoading(wrapper, resolution)
            || !self.canLoad(wrapper, module, resolution) {
            return Ok(());
        }
        self.resolveRoot(wrapper, module, resolution).await?;
        if resolution.contextId == *STATIC_CONTEXT && resolution.inquirer.is_none() {
            self.loadEnhancers(module, &STATIC_CONTEXT, Some(wrapper.clone()),
                wrapper.getEnhancersMetadata().into_iter().filter(|w| w.isTransient()).collect()).await
        } else {
            self.loadEnhancersPerContext(wrapper, module, &resolution.contextId).await
        }
    }
    fn canLoad(&self, wrapper: &InstanceWrapper, module: &Module, resolution: &ResolutionContext) -> bool {
        !wrapper.isDetached() && !(self.container.contextOptions().preview && !module.initOnPreview())
            && (Self::isInContext(wrapper, resolution, None)
                || (resolution.contextId != *STATIC_CONTEXT && wrapper.isDependencyTreeStatic()
                    && !wrapper.isTransient()))
    }
    pub async fn loadController(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>,
    ) -> Result<(), String> {
        self.loadControllerWithContext(wrapper, module, &STATIC_CONTEXT).await
    }
    pub async fn loadControllerWithContext(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>, context: &ContextId,
    ) -> Result<(), String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        self.prepare(module, wrapper)?;
        let resolution = Self::createResolutionContext(context, Some(wrapper.clone()), None);
        if !self.canLoad(wrapper, module, &resolution) { return Ok(()); }
        self.resolveRoot(wrapper, module, &resolution).await?;
        if wrapper.isDependencyTreeStatic() {
            self.loadEnhancers(module, context, Some(wrapper.clone()), wrapper.getEnhancersMetadata()).await
        } else {
            self.loadEnhancersPerContext(wrapper, module, context).await
        }
    }
    pub async fn loadInjectable(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>,
    ) -> Result<(), String> {
        self.loadInjectableWithContext(wrapper, module, &STATIC_CONTEXT, None).await
    }
    pub async fn loadInjectableWithContext(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>, context: &ContextId,
        inquirer: Option<Arc<InstanceWrapper>>,
    ) -> Result<(), String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        self.prepare(module, wrapper)?;
        let resolution = Self::createResolutionContext(context, inquirer, None);
        if !self.canLoad(wrapper, module, &resolution) { return Ok(()); }
        self.resolveRoot(wrapper, module, &resolution).await.map(|_| ())
    }
    pub async fn loadMiddleware(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>,
    ) -> Result<(), String> {
        self.loadMiddlewareWithContext(wrapper, module, &STATIC_CONTEXT, None).await
    }
    pub async fn loadMiddlewareWithContext(
        &self, wrapper: &Arc<InstanceWrapper>, module: &Arc<Module>, context: &ContextId,
        inquirer: Option<Arc<InstanceWrapper>>,
    ) -> Result<(), String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        self.loadPrototype(wrapper);
        self.loadInjectableWithContext(wrapper, module, context,
            inquirer.or_else(|| Some(wrapper.clone()))).await
    }
    /// Native entry point. Scope metadata must be linked even when called
    /// directly, without the application's bootstrap/InstanceLoader pass.
    /// Actual construction cycles are still detected by the settlement graph.
    pub fn loadInstance<'a>(
        &'a self,
        wrapper: &'a Arc<InstanceWrapper>,
        module: &'a Arc<Module>,
        contextId: &'a ContextId,
        inquirer: Option<Arc<InstanceWrapper>>,
    ) -> ResolveFuture<'a> {
        Box::pin(async move {
            let resolution = Self::createResolutionContext(contextId, inquirer, None);
            self.resolveComponentHost(wrapper, module, &resolution)
                .await
        })
    }
    /// Resolve an actual host in the requested scope, including alias and
    /// pending-load handling, returning the native instance instead of a JS
    /// wrapper with an exposed, potentially uninitialized instance field.
    pub fn resolveComponentHost<'a>(
        &'a self,
        wrapper: &'a Arc<InstanceWrapper>,
        module: &'a Arc<Module>,
        resolution: &'a ResolutionContext,
    ) -> ResolveFuture<'a> {
        Box::pin(async move {
            let _graph = self.container.tryGraphReadForModule(module)?;
            self.prepare_graph(module, wrapper, false)?;
            self.resolveRoot(wrapper, module, resolution).await
        })
    }
    fn resolveComponentHostWithSignal<'a>(
        &'a self,
        wrapper: &'a Arc<InstanceWrapper>,
        module: &'a Arc<Module>,
        resolution: &'a ResolutionContext,
        storage: &'a ContextId,
        parent_signal: Option<Arc<SettlementSignal>>,
    ) -> ResolveFuture<'a> {
        self.loadInstanceWithResolution(wrapper, module, resolution, storage, parent_signal)
    }
    fn createResolutionContext(
        context: &ContextId,
        inquirer: Option<Arc<InstanceWrapper>>,
        effective_inquirer_id: Option<String>,
    ) -> ResolutionContext {
        ResolutionContext {
            contextId: context.clone(),
            inquirer,
            effectiveInquirerId: effective_inquirer_id,
        }
    }
    fn getContextInquirerId(
        wrapper: &Arc<InstanceWrapper>,
        inquirer: Option<&Arc<InstanceWrapper>>,
        effective_inquirer_id: Option<String>,
    ) -> Option<String> {
        // Only transient slots are indexed by consumer. An explicit resolve
        // without a caller uses the requested wrapper as its own consumer.
        wrapper.isTransient().then(|| {
            effective_inquirer_id.unwrap_or_else(|| Self::getInquirerId(inquirer.unwrap_or(wrapper)))
        })
    }
    fn getInquirerId(inquirer: &InstanceWrapper) -> String {
        inquirer.runtime_inquirer_id()
    }
    fn getInstanceHost(
        &self,
        wrapper: &InstanceWrapper,
        effective_context: &ContextId,
        inquirer_id: Option<&str>,
    ) -> InstanceHost {
        wrapper.host_for_load(effective_context, inquirer_id)
    }
    /// Top-level entry points which already prepared the entire graph must
    /// not traverse it again before starting the first constructor.
    pub(crate) fn load_prepared<'a>(
        &'a self,
        wrapper: &'a Arc<InstanceWrapper>,
        module: &'a Arc<Module>,
        context: &'a ContextId,
        inquirer: Option<Arc<InstanceWrapper>>,
    ) -> ResolveFuture<'a> {
        Box::pin(async move {
            let resolution = Self::createResolutionContext(context, inquirer, None);
            self.resolveRoot(wrapper, module, &resolution).await
        })
    }
    async fn resolveRoot(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        resolution: &ResolutionContext,
    ) -> Result<Instance, String> {
        let (_, canonical) = self.require_alias_target(module, wrapper)?;
        let storage = self.getContextId(&canonical, &resolution.contextId);
        self.resolveRootAt(wrapper, module, resolution, &storage)
            .await
    }
    async fn resolveRootAt(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        resolution: &ResolutionContext,
        storage: &ContextId,
    ) -> Result<Instance, String> {
        let (_, canonical) = self.require_alias_target(module, wrapper)?;
        if canonical.isDetached() {
            return Err("provider was detached".into());
        }
        if !canonical.isDependencyTreeStatic() && resolution.contextId == *STATIC_CONTEXT {
            return Err(format!("{} requires a request context", canonical.name));
        }
        let effective = storage;
        let id = Self::getContextInquirerId(
            &canonical,
            resolution.inquirer.as_ref(),
            resolution.effectiveInquirerId.clone(),
        );
        let root = self.getInstanceHost(&canonical, effective, id.as_deref());
        let cleanup = DetachedInquirerCleanup {
            wrapper: &canonical,
            inquirer: resolution.inquirer.clone(),
            context: effective,
            inquirer_id: id.clone(),
            host: root.clone(),
        };
        if cleanup.is_detached() {
            return Err("provider inquirer was detached".into());
        }
        let binding = ForwardHost::new(effective, id, &root);
        let instance = self
            .resolveComponentHostWithSignal(wrapper, module, resolution, effective, None)
            .await?;
        self.waitForDeferredHost(&canonical, &root, &binding, resolution, Some(&instance))
            .await?;
        if cleanup.is_detached() {
            return Err("provider inquirer was detached".into());
        }
        Ok(instance)
    }
    /// Observe an already initialized enhancer in the exact context used by
    /// resolution. Exception selection must not run a constructor, allocate
    /// a prototype, or retry a failed provider while handling an error.
    pub(crate) fn read_initialized_instance(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
        context: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
    ) -> Result<Option<Instance>, String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        let (owner, canonical) = self.require_alias_target(module, wrapper)?;
        let _owner_graph = self.container.tryGraphReadForModule(&owner)?;
        if canonical.isDetached() || inquirer.is_some_and(|w| w.isDetached()) {
            return Ok(None);
        }
        let storage = self.getContextId(&canonical, context);
        let id = Self::getContextInquirerId(&canonical, inquirer, None);
        let Some(host) = canonical.lookup(&storage, id.as_deref()) else {
            return Ok(None);
        };
        let slot = host
            .lock()
            .map_err(|_| "exception filter instance slot poisoned")?;
        if !slot.isResolved
            || slot.isPending
            || slot.deferredState.failure().is_some()
            || (!canonical.isNotMetatype() && !slot.isConstructorCalled)
        {
            return Ok(None);
        }
        Ok(canonical
            .with_current_slot(&storage, id.as_deref(), &host, || slot.instance.clone())
            .flatten())
    }
    /// Synchronous DI-09 get() path: observe, never initialize, every
    /// reachable deferred generation before returning an already cached value.
    /// Retain hosts during traversal to avoid address reuse; no nested host locks.
    pub(crate) fn read_static_instance(
        &self,
        wrapper: &Arc<InstanceWrapper>,
    ) -> Result<Instance, String> {
        let root = wrapper
            .lookup(&STATIC_CONTEXT, None)
            .ok_or_else(|| format!("{} has not been initialized", wrapper.name))?;
        let binding = ForwardHost::new(&STATIC_CONTEXT, None, &root);
        let preview_shell = self.container.contextOptions().preview
            && (Self::propertyPrototype(wrapper).is_some() || self.prototypePlan(wrapper).is_some());
        let (value, mut queue) = {
            let slot = root.lock().unwrap();
            if let Some(error) = slot.deferredState.failure() {
                return Err(error);
            }
            if preview_shell && !slot.isResolved && !slot.isPending {
                return slot.instance.clone().ok_or("preview provider has no prototype".into());
            }
            if !slot.isResolved || slot.isPending {
                return Err(format!("{} has not been initialized", wrapper.name));
            }
            (
                slot.instance
                    .clone()
                    .ok_or_else(|| format!("{} has no instance", wrapper.name))?,
                VecDeque::from(slot.deferredLoads.clone()),
            )
        };
        let mut seen = HashSet::from([Arc::as_ptr(&root) as usize]);
        let mut retained = vec![root.clone()];
        while let Some(edge) = queue.pop_front() {
            if let Some(error) = edge.state.failure() {
                return Err(error);
            }
            let Some(target) = edge.wrapper.upgrade().filter(|w| !w.isDetached()) else {
                if edge.forward {
                    return Err("deferred provider was detached or dropped".into());
                }
                continue;
            };
            let Some(host) = edge.target.live_host(&target) else {
                if edge.forward {
                    return Err("deferred provider context or host expired".into());
                }
                continue;
            };
            if seen.insert(Arc::as_ptr(&host) as usize) {
                {
                    let slot = host.lock().unwrap();
                    if let Some(error) = slot.deferredState.failure() {
                        return Err(error);
                    }
                    if !slot.isResolved || slot.isPending || slot.instance.is_none() {
                        return Err("deferred provider is not initialized".into());
                    }
                    queue.extend(slot.deferredLoads.clone());
                }
                retained.push(host);
            }
        }
        if wrapper.isDetached() || binding.live_host(wrapper).is_none() {
            return Err("instance provider was detached or replaced".into());
        }
        Ok(value)
    }
    /// Drain only the graph reachable from this completed host. No global
    /// background tasks, no lock across await, and no wait on an owner while
    /// its constructor is still pending. Cached owners replay failed or
    /// cancelled deferred work using the very same target host generation.
    pub async fn waitForDeferredLoads(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        resolution: &ResolutionContext,
    ) -> Result<(), String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        let (_, wrapper) = self.require_alias_target(module, wrapper)?;
        let inquirer_id = Self::getContextInquirerId(
            &wrapper,
            resolution.inquirer.as_ref(),
            resolution.effectiveInquirerId.clone(),
        );
        let effective = self.getContextId(&wrapper, &resolution.contextId);
        let root = wrapper
            .lookup(&effective, inquirer_id.as_deref())
            .ok_or("deferred root has no instance host")?;
        let binding = ForwardHost::new(&effective, inquirer_id, &root);
        self.waitForDeferredHost(&wrapper, &root, &binding, resolution, None)
            .await
    }
    async fn waitForDeferredHost(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        root: &InstanceHost,
        binding: &ForwardHost,
        resolution: &ResolutionContext,
        expected: Option<&Instance>,
    ) -> Result<(), String> {
        let (state, queue) = {
            let slot = root.lock().unwrap();
            if let Some(error) = slot.deferredState.failure() {
                return Err(error);
            }
            if !slot.isResolved || slot.instance.is_none() {
                return Err("deferred root has not completed construction".into());
            }
            if expected.is_some_and(|value| {
                !slot
                    .instance
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, value))
            }) {
                return Err("deferred root host was replaced during load".into());
            }
            (
                slot.deferredState.clone(),
                VecDeque::from(slot.deferredLoads.clone()),
            )
        };
        if wrapper.isDetached() || binding.live_host(wrapper).is_none() {
            return Err("deferred root host was invalidated during load".into());
        }
        let result = self
            .drainDeferredLoads(queue, vec![root.clone()], resolution)
            .await;
        if let Some(error) = state.failure() {
            return Err(error);
        }
        if let Err(error) = result {
            if binding.context().is_some_and(|storage| {
                Self::tracksDurableGeneration(wrapper, &resolution.contextId, &storage)
            }) {
                DeferredState::invalidate(
                    &GenerationBinding {
                        wrapper: Arc::downgrade(wrapper),
                        host: binding.clone(),
                        state: Arc::downgrade(&state),
                    },
                    &error,
                );
            }
            return Err(error);
        }
        if wrapper.isDetached() || binding.live_host(wrapper).is_none() {
            return Err("deferred root host was invalidated during load".into());
        }
        Ok(())
    }
    /// Wait for the deferred traversals already scheduled for this context
    /// by this Injector (including its clones). Errors remain observable for
    /// the lifetime of the context. Work not yet scheduled is not awaited.
    pub async fn waitForContextDeferredLoads(&self, context: &ContextId) -> Result<(), String> {
        loop {
            let signals = self.contextDeferred.snapshot(context)?;
            if signals.is_empty() {
                return Ok(());
            }
            for signal in signals {
                signal
                    .asPromise()
                    .await
                    .map_err(|error| error.to_string())?;
            }
        }
    }
    async fn drainDeferredLoads(
        &self,
        queue: VecDeque<DeferredLoad>,
        retained: Vec<InstanceHost>,
        resolution: &ResolutionContext,
    ) -> Result<(), String> {
        let guard = (!queue.is_empty() && resolution.contextId != *STATIC_CONTEXT)
            .then(|| self.contextDeferred.register(&resolution.contextId));
        let result = self
            .drainDeferredLoadsInner(queue, retained, resolution)
            .await;
        if let Some(guard) = guard {
            guard.finish(&result);
        }
        result
    }
    async fn drainDeferredLoadsInner(
        &self,
        mut queue: VecDeque<DeferredLoad>,
        mut retained: Vec<InstanceHost>,
        resolution: &ResolutionContext,
    ) -> Result<(), String> {
        let mut seen: HashSet<usize> = retained
            .iter()
            .map(|host| Arc::as_ptr(host) as usize)
            .collect();
        // Retain visited hosts so allocation addresses cannot be reused during traversal.
        while let Some(edge) = queue.pop_front() {
            if let Some(error) = edge.state.failure() {
                return Err(error);
            }
            let Some(wrapper) = edge.wrapper.upgrade().filter(|w| !w.isDetached()) else {
                if edge.forward {
                    return Err("deferred provider was detached or dropped".into());
                }
                continue;
            };
            let Some(host) = edge.target.live_host(&wrapper) else {
                if edge.forward {
                    return Err("deferred provider context or host expired".into());
                }
                continue;
            };
            if !seen.insert(Arc::as_ptr(&host) as usize) {
                continue;
            }
            retained.push(host.clone());
            let already_resolved = host.lock().unwrap().isResolved;
            if !already_resolved {
                let module = edge
                    .module
                    .upgrade()
                    .ok_or("deferred provider module dropped")?;
                let inquirer = edge.inquirer.as_ref().and_then(Weak::upgrade);
                // A durable host can outlive the originating request. Reuse the
                // new request only if it resolves to the exact captured host.
                let request = edge
                    .request
                    .upgrade()
                    .map(|inner| ContextId {
                        id: edge.request_id,
                        inner,
                    })
                    .unwrap_or_else(|| resolution.contextId.clone());
                let storage = edge
                    .target
                    .context()
                    .ok_or("deferred provider context expired")?;
                // Cached consumers own their transient's slot, while the
                // original request still selects durable parents and payload.
                if !wrapper.isTransient() && self.getContextId(&wrapper, &request) != storage {
                    return Err("deferred provider effective context changed".into());
                }
                let resolution = Self::createResolutionContext(
                    &request,
                    inquirer,
                    edge.target.inquirer_id().map(str::to_owned),
                );
                self.loadInstanceWithResolution(&wrapper, &module, &resolution, &storage, None)
                    .await?;
                if let Some(error) = edge.state.failure() {
                    return Err(error);
                }
                if wrapper.isDetached() || edge.target.live_host(&wrapper).is_none() {
                    return Err("deferred provider host was invalidated during load".into());
                }
            }
            queue.extend(host.lock().unwrap().deferredLoads.clone());
        }
        Ok(())
    }
    fn deferred_edge(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
        resolution: &ResolutionContext,
        effective: &ContextId,
        forward: bool,
        order: (Option<usize>, Option<String>),
    ) -> (DeferredLoad, InstanceHost) {
        let inquirer_id = Self::getContextInquirerId(
            wrapper,
            resolution.inquirer.as_ref(),
            resolution.effectiveInquirerId.clone(),
        );
        let host = wrapper.host_for_load(effective, inquirer_id.as_deref());
        let state = host.lock().unwrap().deferredState.clone();
        (
            DeferredLoad {
                module: Arc::downgrade(module),
                wrapper: Arc::downgrade(wrapper),
                request: Arc::downgrade(&resolution.contextId.inner),
                request_id: resolution.contextId.id,
                inquirer: resolution.inquirer.as_ref().map(Arc::downgrade),
                target: ForwardHost::new(effective, inquirer_id, &host),
                state,
                forward,
                order,
            },
            host,
        )
    }
    fn loadInstanceWithResolution<'a>(
        &'a self,
        wrapper: &'a Arc<InstanceWrapper>,
        module: &'a Arc<Module>,
        resolution: &'a ResolutionContext,
        effective: &'a ContextId,
        parent_signal: Option<Arc<SettlementSignal>>,
    ) -> ResolveFuture<'a> {
        Box::pin(async move {
            let contextId = &resolution.contextId;
            let inquirer = &resolution.inquirer;
            if wrapper.isDetached() {
                return Err("provider was detached".into());
            }
            if self.container.contextOptions().preview && !module.initOnPreview() {
                if wrapper.scope() == Scope::DEFAULT
                    && wrapper.isDependencyTreeStatic()
                {
                    return self.read_static_instance(wrapper);
                }
                return Err(format!(
                    "{} cannot be constructed in preview mode",
                    wrapper.name
                ));
            }
            if wrapper.isAlias() {
                let (host, alias) = self.require_alias_target(module, wrapper)?;
                let result = self
                    .loadInstanceWithResolution(&alias, &host, resolution, effective, parent_signal)
                    .await?;
                if alias.isDependencyTreeStatic() && !alias.isTransient() {
                    wrapper.setInstanceByContextId(
                        &STATIC_CONTEXT,
                        InstancePerContext {
                            instance: Some(result.clone()),
                            isResolved: true,
                            ..Default::default()
                        },
                        None,
                    );
                }
                return Ok(result);
            }
            let is_static = wrapper.isDependencyTreeStatic();
            if !is_static && *contextId == *STATIC_CONTEXT {
                return Err(format!("{} requires a request context", wrapper.name));
            }
            let inquirerId = Self::getContextInquirerId(
                wrapper,
                inquirer.as_ref(),
                resolution.effectiveInquirerId.clone(),
            );
            let host = self.getInstanceHost(wrapper, effective, inquirerId.as_deref());
            let cleanup = DetachedInquirerCleanup {
                wrapper,
                inquirer: inquirer.clone(),
                context: effective,
                inquirer_id: inquirerId.clone(),
                host: host.clone(),
            };
            if cleanup.is_detached() {
                return Err("provider inquirer was detached".into());
            }
            let binding = ForwardHost::new(effective, inquirerId.clone(), &host);
            let state = host.lock().unwrap().deferredState.clone();
            let durable = Self::tracksDurableGeneration(wrapper, contextId, effective).then(|| {
                GenerationBinding {
                    wrapper: Arc::downgrade(wrapper),
                    host: binding.clone(),
                    state: Arc::downgrade(&state),
                }
            });
            let (signal, owner) = {
                let mut slot = host.lock().unwrap();
                if let Some(error) = state.failure() {
                    return Err(error);
                }
                if slot.isResolved
                    && let Some(value) = slot.instance.clone()
                {
                    // Drop the slot lock before looking up the live registration.
                    drop(slot);
                    if wrapper.isDetached() || binding.live_host(wrapper).is_none() {
                        return Err("cached provider host was invalidated during load".into());
                    }
                    return Ok(value);
                }
                if slot.isPending {
                    (
                        slot.settlementSignal
                            .clone()
                            .ok_or("pending instance has no settlement signal")?,
                        false,
                    )
                } else {
                    let signal = self.applySettlementSignal(&mut slot);
                    (signal, true)
                }
            };
            // Track a concrete load generation, not the wrapper's most recent
            // load. A wrapper can be pending in several contexts concurrently.
            // Insert the edge before checking: two racing owners cannot both
            // miss a cycle simply because neither published its edge yet.
            if let Some(parent) = parent_signal.as_ref() {
                self.insertSettlementRef(parent, &signal);
                if !owner && signal.isCycle(&Self::settlement_id(parent)) {
                    return Err(
                        crate::errors::exceptions::CircularDependencyException::new(Some(
                            &wrapper.name,
                        ))
                        .to_string(),
                    );
                }
            }
            if !owner {
                signal.asPromise().await.map_err(|e| e.to_string())?;
                if let Some(error) = state.failure() {
                    return Err(error);
                }
                if wrapper.isDetached() {
                    return Err("provider was detached during construction".into());
                }
                if binding.live_host(wrapper).is_none() {
                    return Err("provider instance host was invalidated during construction".into());
                }
                return host
                    .lock()
                    .unwrap()
                    .instance
                    .clone()
                    .ok_or("settled instance missing".into());
            }
            let edges = DeferredEdges::new(state.clone());
            let guard = PendingLoad {
                host,
                signal: signal.clone(),
                completed: false,
                durable,
            };
            let started = Self::getNowTimestamp();
            let result = async {
                if wrapper.token == InjectionToken::named(crate::router::REQUEST) {
                    return contextId.payload()
                        .or_else(crate::router::request::request_providers::noop)
                        .ok_or_else(|| "REQUEST was not registered for this context".to_string());
                }
                // Only the owner of this generation allocates a scoped shell.
                // Run user factories outside the slot lock, including retries.
                let plan = self.prototypePlan(wrapper);
                let automatic = Self::propertyPrototype(wrapper);
                let prototype = plan.map(|plan| &plan.allocate).or(automatic.as_ref());
                let shell = prototype.map(|allocate| {
                    let existing = guard.host.lock().unwrap().instance.clone();
                    existing.unwrap_or_else(|| {
                        let value = allocate();
                        guard.host.lock().unwrap().instance = Some(value.clone());
                        value
                    })
                });
                let args = self
                    .resolveConstructorParamsWithInquirer(
                        wrapper,
                        module,
                        contextId,
                        effective,
                        inquirer.as_ref(),
                        inquirerId.as_deref(),
                        Some(&signal),
                        Some(&edges),
                    )
                    .await?;
                let props = self
                    .resolvePropertiesWithInquirer(
                        wrapper,
                        module,
                        contextId,
                        effective,
                        inquirer.as_ref(),
                        inquirerId.as_deref(),
                        Some(&signal),
                        Some(&edges),
                    )
                    .await?;
                let instance = match (plan, shell) {
                    (None, Some(existing)) => match &self.instanceDecorator {
                        Some(decorate) => decorate(existing),
                        None => existing,
                    },
                    (plan, shell) => self.instantiateWithPrototype(wrapper, args, plan.zip(shell)).await?,
                };
                self.applyProperties(&instance, props)?;
                let depth = wrapper
                    .getCtorMetadata()
                    .into_iter()
                    .flatten()
                    .chain(
                        wrapper
                            .getPropertiesMetadata()
                            .into_iter()
                            .map(|p| p.wrapper),
                    )
                    .map(|w| w.hierarchyLevel())
                    .max()
                    .unwrap_or(0);
                wrapper.set_hierarchyLevel(depth + 1);
                wrapper.set_initTime(started.elapsed());
                Ok(instance)
            }
            .await;
            let result = if wrapper.isTransient() && cleanup.is_detached() {
                Err("provider inquirer was detached during construction".into())
            } else {
                result
            };
            guard.finish(
                wrapper,
                effective,
                inquirerId.as_deref(),
                result,
                edges.edges.into_inner().unwrap(),
            )
        })
    }
    fn settlement_id(signal: &Arc<SettlementSignal>) -> String {
        // A Weak reference in the parent's graph prevents allocation identity
        // reuse until that edge is released. No global wrapper-latest signal.
        format!("{:p}", Arc::as_ptr(signal))
    }
    fn insertSettlementRef(&self, parent: &Arc<SettlementSignal>, target: &Arc<SettlementSignal>) {
        parent.insertRef(SettlementSignalRef {
            id: Self::settlement_id(target),
            settlementSignal: Some(Arc::downgrade(target)),
        });
    }
    pub fn applySettlementSignal(&self, slot: &mut InstancePerContext) -> Arc<SettlementSignal> {
        let signal = Arc::new(SettlementSignal::new());
        slot.isPending = true;
        slot.settlementSignal = Some(signal.clone());
        signal
    }
    pub async fn resolveConstructorParams(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
    ) -> Result<Vec<Option<Instance>>, String> {
        self.loadCtorMetadata(wrapper, module, context, inquirer)
            .await
    }
    /// Resolve the native constructor descriptor in declaration order, using
    /// the prepared metadata only when its registration is still current.
    /// Unlike a raw JS wrapper array this also handles absent optional slots.
    pub async fn loadCtorMetadata(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
    ) -> Result<Vec<Option<Instance>>, String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        self.prepare_graph(module, wrapper, false)?;
        let storage = self.getContextId(wrapper, context);
        self.resolveConstructorParamsWithInquirer(
            wrapper, module, context, &storage, inquirer, None, None, None,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)] // explicit resolution context and host-local replay collector
    async fn resolveConstructorParamsWithInquirer(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
        owner_storage: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
        inquirerId: Option<&str>,
        parent_signal: Option<&Arc<SettlementSignal>>,
        edges: Option<&DeferredEdges>,
    ) -> Result<Vec<Option<Instance>>, String> {
        // prepare() has already linked the whole graph. Poll independent loads
        // concurrently and preserve argument order, even if factories finish out of order.
        let dependencies = self.dependencies(wrapper);
        let snapshot = (*context != *STATIC_CONTEXT && !dependencies.is_empty())
            .then(|| wrapper.getCtorMetadata())
            .filter(|items| Self::hasDenseCtorMetadata(items, dependencies.len()));
        let inputs = dependencies.into_iter().enumerate().map(|(i, spec)| {
            let cached = snapshot.as_ref().and_then(|items| items[i].clone());
            (spec, cached, Some(i), None)
        }).collect();
        self.resolveBatch(wrapper, module, context, owner_storage, inquirer, inquirerId,
            parent_signal, edges, inputs).await
    }

    // Resolve siblings in completion order but construct arguments in declaration
    // order. On error only the remaining work moves to a runtime task. Cancellation
    // before any error still drops the owned futures and their pending guards.
    #[allow(clippy::too_many_arguments)]
    async fn resolveBatch(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
        storage: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
        id: Option<&str>,
        signal: Option<&Arc<SettlementSignal>>,
        edges: Option<&DeferredEdges>,
        inputs: Vec<(DependencySpec, Option<Arc<InstanceWrapper>>, Option<usize>, Option<String>)>,
    ) -> Result<Vec<Option<Instance>>, String> {
        if inputs.len() <= 1 {
            let Some((spec, cached, index, key)) = inputs.into_iter().next() else {
                return Ok(Vec::new());
            };
            return self.resolveParam(wrapper, module, &spec, cached, context, storage, inquirer,
                id, index, key.as_deref(), signal, edges).await.map(|item| vec![item]);
        }
        let mut output = vec![None; inputs.len()];
        let mut pending = FuturesUnordered::new();
        for (position, (spec, cached, index, key)) in inputs.into_iter().enumerate() {
            let injector = self.clone();
            let (wrapper, module) = (wrapper.clone(), module.clone());
            let (context, storage) = (context.clone(), storage.clone());
            let (inquirer, id) = (inquirer.cloned(), id.map(str::to_owned));
            let signal = signal.cloned();
            let local = edges.map(|queue| DeferredEdges::new(queue.owner.clone()));
            pending.push(async move {
                let value = injector.resolveParam(&wrapper, &module, &spec, cached,
                    &context, &storage, inquirer.as_ref(), id.as_deref(), index,
                    key.as_deref(), signal.as_ref(), local.as_ref()).await;
                (position, value, local)
            });
        }
        while let Some((index, result, local)) = pending.next().await {
            match result {
                Ok(value) => output[index] = value,
                Err(error) => {
                    self.releaseDetachedWrappersOnSettle(module, pending).await;
                    return Err(error);
                }
            }
            if let (Some(queue), Some(local)) = (edges, local) {
                queue.edges.lock().unwrap().extend(local.edges.into_inner().unwrap());
            }
        }
        Ok(output)
    }
    // The sibling futures own their cleanup guards. A staged graph cannot
    // escape its transaction, and an executor-free caller must drive its own
    // work. On a published graph retain a read lease until the final drop.
    async fn releaseDetachedWrappersOnSettle<F>(
        &self, module: &Module, mut pending: FuturesUnordered<F>,
    ) where F: Future + Send + 'static, F::Output: Send {
        if pending.is_empty() { return; }
        if self.container.canDetachGraphRead()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
            && let Ok(graph) = self.container.tryGraphReadForModule(module)
        {
            runtime.spawn(async move {
                let _graph = graph;
                while pending.next().await.is_some() {}
            });
        } else {
            while pending.next().await.is_some() {}
        }
    }
    fn hasDenseCtorMetadata(items: &[Option<Arc<InstanceWrapper>>], expected: usize) -> bool {
        items.len() == expected && items.iter().all(Option::is_some)
    }
    pub async fn resolveSingleParam(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        spec: &DependencySpec,
        context: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
    ) -> Result<Option<Instance>, String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        let storage = self.getContextId(wrapper, context);
        self.resolveParam(
            wrapper,
            module,
            spec,
            None,
            context,
            &storage,
            inquirer,
            None,
            self.dependencies(wrapper)
                .iter()
                .position(|d| d.token == spec.token),
            None,
            None,
            None,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn resolveParam(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        spec: &DependencySpec,
        cached: Option<Arc<InstanceWrapper>>,
        context: &ContextId,
        owner_storage: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
        inquirerId: Option<&str>,
        index: Option<usize>,
        property: Option<&str>,
        parent_signal: Option<&Arc<SettlementSignal>>,
        edges: Option<&DeferredEdges>,
    ) -> Result<Option<Instance>, String> {
        let inject_parent = match cached.as_ref() {
            Some(item) if Self::isInquirerToken(&spec.token)
                && item.token == spec.token && !item.isDetached()
                && module.getProviderByKey(&spec.token)
                    .is_some_and(|current| Arc::ptr_eq(item, &current)) =>
                Self::isInquirerRequest(item, inquirer),
            _ => Self::isInquirer(&spec.token, inquirer),
        };
        if inject_parent {
            self.addDependencyMetadata(
                wrapper,
                None,
                &InjectorDependencyContext {
                    index,
                    key: property.map(str::to_owned),
                    ..Default::default()
                },
                spec.property_symbol,
            );
            return Ok(self.resolveInquirerInstance(
                wrapper,
                spec,
                inquirer,
                context,
                owner_storage,
                inquirerId,
            ));
        }
        let dependency_context = InjectorDependencyContext {
            index,
            key: property.map(str::to_owned),
            ..Default::default()
        };
        let prepared = cached.and_then(|target| {
            Self::validatePreparedDependency(module, wrapper, spec, target)
        });
        let (host, dependency) = match prepared {
            Some(link) => link,
            None => {
                let Some(link) = self.resolveSingleParamWrapper(wrapper, module, Some(spec), &dependency_context)? else {
                    return Ok(None);
                };
                link
            }
        };
        let (host, dependency) = match self.require_alias_target(&host, &dependency) {
            Ok(link) => link,
            Err(_) if spec.optional && !Self::isLoadOfFoundDependency(true, context) => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if edges.is_none() {
            // Direct parameter/property APIs may run before bootstrap. Resolve
            // the actual target graph before choosing a scoped instance host.
            self.prepare_graph(&host, &dependency, false)?;
        }
        let (resolution, target_storage) = self.getEffectiveResolutionContext(
            wrapper,
            &dependency,
            inquirer,
            context,
            owner_storage,
            inquirerId,
        );
        if let Some(factory) = &spec.deferred {
            Self::validate_forward_ref(wrapper, &dependency)?;
            if owner_storage != context
                && target_storage != *STATIC_CONTEXT
                && *owner_storage != target_storage
            {
                return Err(
                    "forwardRef owner outlives a target in a different scoped context".into(),
                );
            }
            let (edge, _) = self.deferred_edge(
                &host,
                &dependency,
                &resolution,
                &target_storage,
                true,
                (index, property.map(str::to_owned)),
            );
            let reference = factory(Arc::downgrade(&dependency), Some(edge.target.clone()));
            if let Some(edges) = edges {
                edges.own_transient(&dependency, &edge)?;
                edges.push(edge);
            } else {
                // No enclosing constructor owns a deferred queue. Finish the
                // target closure before returning a standalone typed handle.
                self.drainDeferredLoads(VecDeque::from([edge]), Vec::new(), &resolution)
                    .await?;
            }
            return Ok(Some(reference));
        }
        if self.shouldInjectDurablePayload(&dependency, wrapper, inquirer, context) {
            return Ok(context.payload());
        }
        let (edge, slot) = self.deferred_edge(
            &host,
            &dependency,
            &resolution,
            &target_storage,
            false,
            (index, property.map(str::to_owned)),
        );
        if let Some(edges) = edges {
            edges.own_transient(&dependency, &edge)?;
        }
        let result = if edges.is_none() {
            self.resolveRootAt(&dependency, &host, &resolution, &target_storage)
                .await
        } else {
            self.resolveComponentHostWithSignal(
                &dependency,
                &host,
                &resolution,
                &target_storage,
                parent_signal.cloned(),
            )
            .await
        };
        match result {
            // Found optional failures are tolerated only for static loading.
            Err(_) if spec.optional && !Self::isLoadOfFoundDependency(true, context) => Ok(None),
            Ok(value) => {
                if let Some(edges) = edges {
                    if let Some(error) = edge.state.failure() {
                        return Err(error);
                    }
                    if edge.target.live_host(&dependency).is_none() {
                        return Err("dependency host was invalidated during load".into());
                    }
                    let current = slot.lock().unwrap();
                    if !current
                        .instance
                        .as_ref()
                        .is_some_and(|instance| Arc::ptr_eq(instance, &value))
                    {
                        return Err("dependency host was replaced during load".into());
                    }
                    let track = !current.deferredLoads.is_empty()
                        || Self::tracksDurableGeneration(wrapper, context, owner_storage);
                    drop(current);
                    if track {
                        edges.push(edge);
                    }
                }
                Ok(Some(value))
            }
            Err(error) => Err(error),
        }
    }
    // INQUIRER may observe the parent's explicitly allocated shell while
    // construction is pending. Never create a second parent or expose raw memory.
    fn resolveInquirerInstance(
        &self,
        wrapper: &InstanceWrapper,
        spec: &DependencySpec,
        inquirer: Option<&Arc<InstanceWrapper>>,
        context: &ContextId,
        owner_storage: &ContextId,
        owner_inquirer_id: Option<&str>,
    ) -> Option<Instance> {
        let parent = inquirer.filter(|w| !w.isDetached())?;
        let mut effective = self.getContextId(parent, context);
        let parent_id = if parent.isTransient() {
            effective = owner_storage.clone();
            if !wrapper.isTransient() {
                return None;
            }
            let id = owner_inquirer_id?;
            let root = parent.runtime_inquirer_id();
            Some(if id == root.as_str() { id } else { id.strip_suffix(&format!(":{root}"))? })
        } else {
            if parent.isDependencyTreeStatic() {
                effective = STATIC_CONTEXT.clone();
            }
            None
        };
        let host = parent.lookup(&effective, parent_id)?;
        // Bind to this exact host generation. No recursive construction and
        // no strong cycle, even when the parent has no allocatable prototype.
        if let Some(factory) = &spec.deferred {
            let slot = host.lock().unwrap();
            if (!slot.isPending && !slot.isResolved) || slot.deferredState.failure().is_some() {
                return None;
            }
            drop(slot);
            let binding = ForwardHost::new(&effective, parent_id.map(str::to_owned), &host);
            return Some(factory(Arc::downgrade(parent), Some(binding)));
        }
        let has_shell = self.prototypePlan(parent).is_some() || Self::propertyPrototype(parent).is_some();
        let slot = host.lock().unwrap();
        if (slot.isResolved || (slot.isPending && has_shell)) && slot.deferredState.failure().is_none() {
            slot.instance.clone()
        } else {
            None
        }
    }
    fn isInquirerToken(token: &InjectionToken) -> bool {
        matches!(token, InjectionToken::String(name) if name == crate::injector::INQUIRER)
    }
    fn isInquirer(token: &InjectionToken, parent: Option<&Arc<InstanceWrapper>>) -> bool {
        parent.is_some() && Self::isInquirerToken(token)
    }
    fn isInquirerRequest(item: &InstanceWrapper, parent: Option<&Arc<InstanceWrapper>>) -> bool {
        parent.is_some() && item.isTransient() && item.name == crate::injector::INQUIRER
    }
    fn isLoadOfFoundDependency(isFound: bool, context: &ContextId) -> bool {
        isFound && *context != *STATIC_CONTEXT
    }
    fn getEffectiveInquirer<'a>(
        wrapper: &'a Arc<InstanceWrapper>,
        dependency: &InstanceWrapper,
        parent: Option<&'a Arc<InstanceWrapper>>,
    ) -> &'a Arc<InstanceWrapper> {
        // Propagate the consumer through transient chains without writing a
        // root pointer on the shared wrapper during concurrent requests.
        if dependency.isTransient() && wrapper.isTransient() {
            parent.unwrap_or(wrapper)
        } else {
            wrapper
        }
    }
    fn getEffectiveInquirerId(
        wrapper: &InstanceWrapper,
        dependency: &InstanceWrapper,
        consumer: &InstanceWrapper,
        storage: &ContextId,
        inquirerId: Option<&str>,
    ) -> Option<String> {
        if !dependency.isTransient() {
            return None;
        }
        if *storage == *STATIC_CONTEXT && wrapper.isTransient() {
            if let Some(parent) = inquirerId {
                return Some(format!("{parent}:{}", Self::getInquirerId(wrapper)));
            }
            if !std::ptr::eq(wrapper, consumer) {
                return Some(format!("{}:{}", Self::getInquirerId(consumer), Self::getInquirerId(wrapper)));
            }
        }
        Some(Self::getInquirerId(consumer))
    }
    fn getTransientAncestorId(
        &self,
        wrapper: &InstanceWrapper,
        dependency: &InstanceWrapper,
        context: &ContextId,
        inquirer_id: Option<&str>,
    ) -> Option<String> {
        if !wrapper.isTransient() || !dependency.isTransient() {
            return None;
        }
        let chain = inquirer_id?;
        if std::ptr::eq(wrapper, dependency) {
            return Some(chain.to_owned());
        }
        // The internal chain appends each transient owner's runtime id
        // after its inquirer slot. The prefix immediately preceding a
        // repeated runtime id is that ancestor's original slot key.
        let marker = format!(":{}", dependency.runtime_inquirer_id());
        let prefix = chain
            .match_indices(marker.as_str())
            .filter_map(|(at, part)| {
                let suffix = &chain[at + part.len()..];
                (at != 0 && (suffix.is_empty() || suffix.starts_with(':'))).then_some(&chain[..at])
            })
            .last()?;
        let effective = self.getContextId(dependency, context);
        dependency.lookup(&effective, Some(prefix))?;
        Some(prefix.to_owned())
    }
    fn getEffectiveResolutionContext(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        dependency: &InstanceWrapper,
        parent: Option<&Arc<InstanceWrapper>>,
        context: &ContextId,
        owner_storage: &ContextId,
        inquirer_id: Option<&str>,
    ) -> (ResolutionContext, ContextId) {
        let mut storage = self.getContextId(dependency, context);
        let mut request = context.clone();
        if dependency.isTransient() {
            if *owner_storage == *STATIC_CONTEXT && dependency.isDependencyTreeStatic() {
                storage = STATIC_CONTEXT.clone();
                request = STATIC_CONTEXT.clone();
            } else if *owner_storage != *STATIC_CONTEXT
                && owner_storage != context
                && (dependency.isDependencyTreeStatic() || dependency.isDependencyTreeDurable())
            {
                // A cached durable consumer owns its transient descendants.
                // Do not replace the request: REQUEST payload and other durable
                // targets still use the caller's original context strategy.
                storage = owner_storage.clone();
            }
        }
        let consumer = Self::getEffectiveInquirer(wrapper, dependency, parent);
        let resolution = Self::createResolutionContext(
            &request,
            Some(consumer.clone()),
            self.getTransientAncestorId(wrapper, dependency, &storage, inquirer_id)
                .or_else(|| Self::getEffectiveInquirerId(
                    wrapper, dependency, consumer, &storage, inquirer_id,
                )),
        );
        (resolution, storage)
    }
    fn tracksDurableGeneration(
        wrapper: &InstanceWrapper,
        request: &ContextId,
        storage: &ContextId,
    ) -> bool {
        if wrapper.isTransient() {
            storage != request && *storage != *STATIC_CONTEXT
        } else {
            !wrapper.isDependencyTreeStatic() && wrapper.isDependencyTreeDurable()
        }
    }
    fn shouldInjectDurablePayload(
        &self,
        dependency: &InstanceWrapper,
        dependent: &InstanceWrapper,
        parentInquirer: Option<&Arc<InstanceWrapper>>,
        context: &ContextId,
    ) -> bool {
        if dependency.token != InjectionToken::named(crate::router::REQUEST)
            || context.payload().is_none()
        {
            return false;
        }
        let host = if dependent.isTransient() {
            parentInquirer.map(Arc::as_ref)
        } else {
            Some(dependent)
        };
        host.is_some_and(|host| self.resolveParentContext(host, context) != *context)
    }
    fn hasCompletePropertiesMetadata(
        properties: &[PropertyDependencySpec],
        metadata: &[super::instance_wrapper::PropertyMetadata],
    ) -> bool {
        properties.iter().all(|property| metadata.iter().any(|item| item.symbol == property.dependency.property_symbol && (item.symbol.is_some() || item.key == property.key)))
    }
    pub async fn resolveProperties(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
    ) -> Result<Vec<ResolvedProperty>, String> {
        self.loadPropertiesMetadata(wrapper, module, context, inquirer)
            .await
    }
    /// Resolve property descriptors and retain their typed setters. Missing
    /// or stale metadata is revalidated against the current provider graph.
    pub async fn loadPropertiesMetadata(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
    ) -> Result<Vec<ResolvedProperty>, String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        self.prepare_graph(module, wrapper, false)?;
        let storage = self.getContextId(wrapper, context);
        self.resolvePropertiesWithInquirer(
            wrapper, module, context, &storage, inquirer, None, None, None,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)] // same native dependency resolution inputs as constructor
    async fn resolvePropertiesWithInquirer(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
        owner_storage: &ContextId,
        inquirer: Option<&Arc<InstanceWrapper>>,
        inquirerId: Option<&str>,
        parent_signal: Option<&Arc<SettlementSignal>>,
        edges: Option<&DeferredEdges>,
    ) -> Result<Vec<ResolvedProperty>, String> {
        // Standard useFactory has no property specs. A native factory may
        // explicitly supply setters for its result, just like a class.
        let properties = self.reflectProperties(wrapper);
        let snapshot = (*context != *STATIC_CONTEXT && !properties.is_empty())
            .then(|| wrapper.getPropertiesMetadata())
            .filter(|items| Self::hasCompletePropertiesMetadata(&properties, items));
        let mut setters = Vec::with_capacity(properties.len());
        let inputs = properties.into_iter().map(|prop| {
            let cached = snapshot.as_ref().and_then(|items| items.iter()
                .find(|item| item.symbol == prop.dependency.property_symbol && (item.symbol.is_some() || item.key == prop.key)).map(|item| item.wrapper.clone()));
            setters.push(prop.setter);
            (prop.dependency, cached, None, Some(prop.key))
        }).collect();
        let values = self.resolveBatch(wrapper, module, context, owner_storage, inquirer,
            inquirerId, parent_signal, edges, inputs).await?;
        Ok(setters.into_iter().zip(values).collect())
    }
    pub fn applyProperties(
        &self,
        instance: &Instance,
        properties: Vec<ResolvedProperty>,
    ) -> Result<(), String> {
        for (setter, value) in properties {
            if value.is_some() {
                setter(instance, value)?;
            }
        }
        Ok(())
    }
    pub async fn instantiateClass(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        instances: Vec<Option<Instance>>,
    ) -> Result<Instance, String> {
        let shell = self.prototypePlan(wrapper).map(|plan| (plan, (plan.allocate)()));
        self.instantiateWithPrototype(wrapper, instances, shell).await
    }
    async fn instantiateWithPrototype(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        instances: Vec<Option<Instance>>,
        shell: Option<(&super::container::PrototypePlan, Instance)>,
    ) -> Result<Instance, String> {
        let constructor = wrapper
            .native_constructor()
            .ok_or_else(|| format!("native constructor not registered for {}", wrapper.name))?;
        let value = (constructor.factory)(instances).await?;
        let value = if let Some((plan, shell)) = shell {
            (plan.initialize)(&shell, &value)?;
            shell
        } else {
            value
        };
        Ok(match &self.instanceDecorator {
            Some(decorate) => decorate(value),
            None => value,
        })
    }
    /// Collection overload for callers that only have the prototype or an
    /// earlier wrapper. Look up the current registration before resolving it.
    pub async fn loadPerContextFromCollection(
        &self,
        instance: &Instance,
        module: &Arc<Module>,
        collection: HostCollection,
        context: &ContextId,
        wrapper: Option<&Arc<InstanceWrapper>>,
    ) -> Result<Instance, String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        let target = if let Some(wrapper) = wrapper {
            module.getWrapper(&wrapper.token, collection).ok_or("instance not registered in module collection")?
        } else {
            let token = InjectionToken::Type(crate::helpers::class_ref_registry::getClassRef(instance));
            module.getWrapper(&token, collection).or_else(|| {
                let entries = match collection {
                    HostCollection::Providers => module.providers(),
                    HostCollection::Controllers => module.controllers(),
                    HostCollection::Injectables => module.injectables(),
                    HostCollection::Middlewares => module.middlewares(),
                };
                entries.into_iter().map(|(_, item)| item).find(|item| {
                    !item.isAlias() && !item.isDetached()
                        && item.lookup(&STATIC_CONTEXT, None).is_some_and(|host| {
                            host.lock().unwrap().instance.as_ref().is_some_and(|v| Arc::ptr_eq(v, instance))
                        })
                })
            }).ok_or("instance not registered in module collection")?
        };
        let result = self.loadPerContext(&target, module, context).await?;
        self.waitForContextDeferredLoads(context).await?;
        Ok(result)
    }
    pub async fn loadPerContext(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
    ) -> Result<Instance, String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        self.prepare(module, wrapper)?;
        let instance = self
            .load_prepared(wrapper, module, context, Some(wrapper.clone()))
            .await?;
        self.loadEnhancersPerContext(wrapper, module, context)
            .await?;
        Ok(instance)
    }
    pub async fn loadEnhancersPerContext(
        &self,
        wrapper: &Arc<InstanceWrapper>,
        module: &Arc<Module>,
        context: &ContextId,
    ) -> Result<(), String> {
        self.load_enhancers_per_context_with(
            module,
            context,
            Some(wrapper.clone()),
            wrapper.getEnhancersMetadata(),
        )
        .await
    }
    /// Native alternative to the optional upstream enhancer-list/inquirer
    /// parameters. Does not register the list on the host dependency tree.
    pub async fn load_enhancers_per_context_with(
        &self,
        module: &Arc<Module>,
        context: &ContextId,
        inquirer: Option<Arc<InstanceWrapper>>,
        enhancers: Vec<Arc<InstanceWrapper>>,
    ) -> Result<(), String> {
        let _graph = self.container.tryGraphReadForModule(module)?;
        if *context == *STATIC_CONTEXT {
            return Ok(());
        }
        self.loadEnhancers(module, context, inquirer, enhancers)
            .await
    }
    async fn loadEnhancers(
        &self,
        module: &Arc<Module>,
        context: &ContextId,
        inquirer: Option<Arc<InstanceWrapper>>,
        enhancers: Vec<Arc<InstanceWrapper>>,
    ) -> Result<(), String> {
        let mut pending: FuturesUnordered<_> = enhancers.into_iter().map(|enhancer| {
            let injector = self.clone();
            let (owner, request, consumer) = (module.clone(), context.clone(), inquirer.clone());
            async move { injector.loadEnhancer(&owner, &request, consumer, enhancer).await }
        }).collect();
        while let Some(result) = pending.next().await {
            if let Err(error) = result {
                self.releaseDetachedWrappersOnSettle(module, pending).await;
                return Err(error);
            }
        }
        Ok(())
    }
    fn enhancer_owner(&self, module: &Arc<Module>, enhancer: &Arc<InstanceWrapper>) -> Arc<Module> {
        let owns = |m: &Module| {
            m.getWrapper(&enhancer.token, HostCollection::Injectables)
                .is_some_and(|w| Arc::ptr_eq(&w, enhancer))
                || m.getProviderByKey(&enhancer.token)
                    .is_some_and(|w| Arc::ptr_eq(&w, enhancer))
        };
        if owns(module) {
            return module.clone();
        }
        self.container
            .getModules()
            .values()
            .into_iter()
            .find(|m| owns(m))
            .unwrap_or_else(|| module.clone())
    }
    async fn loadEnhancer(
        &self,
        module: &Arc<Module>,
        context: &ContextId,
        inquirer: Option<Arc<InstanceWrapper>>,
        enhancer: Arc<InstanceWrapper>,
    ) -> Result<(), String> {
        let owner = self.enhancer_owner(module, &enhancer);
        self.prepare(&owner, &enhancer)?;
        // APP_* wrappers are linked for scope/graph inspection. The native
        // global pipeline resolves them once in its own request context;
        // avoid a duplicate controller-specific transient construction.
        let application_enhancer = enhancer.enhancer_subtype().is_some()
            && matches!(&enhancer.token, InjectionToken::String(name) if name.split_once(" (UUID: ").is_some_and(|(key, _)| crate::constants::ENHANCER_TOKEN_TO_SUBTYPE_MAP.iter().any(|(token, _)| *token == key)))
            && owner
                .getProviderByKey(&enhancer.token)
                .or_else(|| owner.getWrapper(&enhancer.token, HostCollection::Injectables))
                .is_some_and(|w| Arc::ptr_eq(&w, &enhancer));
        if application_enhancer {
            return Ok(());
        }
        self.load_prepared(&enhancer, &owner, context, inquirer)
            .await
            .map(|_| ())
    }
    fn getTokenName(token: &InjectionToken, module: &Module) -> String {
        match token {
            InjectionToken::String(name) => name.clone(),
            InjectionToken::Symbol(id) => format!("Symbol({id})"),
            InjectionToken::Type(_) => token.reflectedName().map(crate::helpers::messages::shortClassName).map(str::to_owned)
                .or_else(|| module.getProviderByKey(token)
                    .map(|provider| provider.name.clone())
                    .filter(|name| !name.is_empty()))
                .unwrap_or_else(|| format!("{token:?}")),
        }
    }
    fn printResolvingDependenciesLog(token: &InjectionToken, wrapper: &InstanceWrapper, module: &Module) {
        if super::helpers::is_debug_mode_util::isDebugMode() {
            let name = Self::getTokenName(token, module);
            let dependent = if wrapper.name.is_empty() {
                "unknown"
            } else if matches!(&wrapper.token, InjectionToken::Type(_)) {
                crate::helpers::messages::shortClassName(&wrapper.name)
            } else {
                wrapper.name.as_str()
            };
            let alias = if dependent == name { " (alias)" } else { "" };
            nest_common::Logger::new("Injector").log(format!(
                "Resolving dependency {name} in the {dependent} provider{alias}"
            ));
        }
    }
    fn printLookingForProviderLog(token: &InjectionToken, module: &Module) {
        if super::helpers::is_debug_mode_util::isDebugMode() {
            nest_common::Logger::new("Injector").log(format!(
                "Looking for {} in {}",
                Self::getTokenName(token, module),
                crate::helpers::messages::shortClassName(&module.name())
            ));
        }
    }
    fn printFoundInModuleLog(token: &InjectionToken, module: &Module) {
        if super::helpers::is_debug_mode_util::isDebugMode() {
            nest_common::Logger::new("Injector").log(format!(
                "Found {} in {}",
                Self::getTokenName(token, module),
                crate::helpers::messages::shortClassName(&module.name())
            ));
        }
    }
    fn getContextId(&self, wrapper: &InstanceWrapper, context: &ContextId) -> ContextId {
        if !wrapper.isTransient() && wrapper.isDependencyTreeStatic() {
            // A strategy observes the lookup even for singleton dependencies.
            // The static wrapper still stores exactly one instance, independent
            // of which tenant the strategy selected for the request.
            if *context != *STATIC_CONTEXT {
                context.getParent(&HostComponentInfo {
                    token: wrapper.token.clone(),
                    isTreeDurable: false,
                });
            }
            return STATIC_CONTEXT.clone();
        }
        self.resolveParentContext(wrapper, context)
    }
    fn resolveParentContext(&self, wrapper: &InstanceWrapper, context: &ContextId) -> ContextId {
        // A custom strategy receives non-durable hosts too. It decides
        // whether to return the request itself or a parent context.
        context.getParent(&HostComponentInfo {
            token: wrapper.token.clone(),
            isTreeDurable: !wrapper.isTransient() && wrapper.isDependencyTreeDurable(),
        }).unwrap_or_else(|| context.clone())
    }
}

#[cfg(test)]
mod review_contracts {
    use super::*;

    fn injector() -> Injector {
        Injector::new(Arc::new(NestContainer::new(None, Default::default())))
    }
    fn wrapper(name: &str, scope: Scope) -> Arc<InstanceWrapper> {
        let mut m = InstanceWrapperMetadata::new(InjectionToken::named(name), name);
        m.scope = scope;
        InstanceWrapper::new(m)
    }

    #[test]
    fn transient_inquirer_predicates_and_dense_metadata_match_context() {
        let parent = wrapper("parent", Scope::DEFAULT);
        let consumer = wrapper("child", Scope::TRANSIENT);
        let marker = wrapper(crate::injector::INQUIRER, Scope::TRANSIENT);
        let token = &marker.token;
        assert!(!Injector::isInquirer(token, None));
        assert!(Injector::isInquirer(token, Some(&parent)));
        assert!(!Injector::isInquirer(&consumer.token, Some(&parent)));
        assert!(!Injector::isInquirerRequest(&marker, None));
        assert!(Injector::isInquirerRequest(&marker, Some(&parent)));
        assert!(!Injector::isInquirerRequest(
            &wrapper(crate::injector::INQUIRER, Scope::REQUEST),
            Some(&parent)
        ));
        assert!(Arc::ptr_eq(
            Injector::getEffectiveInquirer(&consumer, &marker, Some(&parent)),
            &parent
        ));
        assert!(Arc::ptr_eq(
            Injector::getEffectiveInquirer(&consumer, &marker, None),
            &consumer
        ));
        assert!(Arc::ptr_eq(
            Injector::getEffectiveInquirer(&consumer, &parent, Some(&parent)),
            &consumer
        ));
        assert!(!Injector::isLoadOfFoundDependency(true, &STATIC_CONTEXT));
        assert!(!Injector::isLoadOfFoundDependency(false, &ContextId::new()));
        assert!(Injector::isLoadOfFoundDependency(true, &ContextId::new()));
        assert!(Injector::hasDenseCtorMetadata(&[Some(parent.clone())], 1));
        assert!(!Injector::hasDenseCtorMetadata(&[Some(parent), None], 2));
        assert!(!Injector::hasDenseCtorMetadata(&[], 1));
    }

    #[test]
    fn constructor_and_symbol_metadata_do_not_conflate_labels_with_identity() {
        let injector = injector();
        let host = wrapper("host", Scope::DEFAULT);
        let a = InjectionToken::named("db");
        let b = InjectionToken::Symbol(8);
        let mut ctor = NativeConstructor::sync(
            vec![
                DependencySpec::required(a.clone()),
                DependencySpec::optional(b.clone()).selfDeclared(),
            ],
            |_| panic!("metadata inspection must not instantiate"),
        );
        ctor.properties.push(PropertyDependencySpec {
            key: "same".into(),
            dependency: DependencySpec::required(a.clone()).withPropertySymbol(7),
            setter: Arc::new(|_, _| panic!("metadata inspection must not inject")),
        });
        host.set_native_constructor(ctor);
        assert_eq!(injector.reflectConstructorParams(&host), [a, b.clone()]);
        assert_eq!(injector.reflectOptionalParams(&host), [1]);
        assert_eq!(injector.reflectSelfParams(&host), [(1, b)]);
        let deps = injector.getFactoryProviderDependencies(&host);
        assert!(!deps[0].optional && deps[1].optional);
        let properties = injector.reflectProperties(&host);
        assert_eq!(properties.len(), 1);
        for (symbol, key, expected) in [
            (None, "same", false),
            (Some(8), "same", false),
            (Some(7), "other", true),
        ] {
            let cached = PropertyMetadata {
                key: key.into(),
                symbol,
                wrapper: host.clone(),
            };
            assert_eq!(
                Injector::hasCompletePropertiesMetadata(&properties, &[cached]),
                expected
            );
        }
    }

    #[test]
    fn injector_log_messages_and_once_per_class_warning() {
        // Keep NEST_DEBUG and global Logger changes in this probe process only.
        const CHILD: &str = "NESTRS_INJECTOR_LOG_PROBE";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("injector_log_messages_and_once_per_class_warning")
                .arg("--nocapture")
                .env(CHILD, "1")
                .env("NEST_DEBUG", "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        struct Capture(Mutex<Vec<String>>);
        impl nest_common::LoggerService for Capture {
            fn write(&self, entry: nest_common::LogEntry) {
                self.0
                    .lock()
                    .unwrap()
                    .push(entry.message.as_str().unwrap().into());
            }
        }
        struct Orders;
        struct Database;
        let injector = injector();
        let module = Module::new::<Orders>("Orders");
        let token = module.addProvider(crate::injector::module::ProviderRegistration::class::<
            Database,
        >("Database", Scope::DEFAULT, None));
        let host = module.getProviderByKey(&token).unwrap();
        host.set_native_metadata(vec![
            nest_common::contracts::metadata::NativeMetadataEntry {
                key: "nest:missing_constructor_param".into(),
                method: None,
                value: nest_common::MetadataValue::Number(2.),
            },
        ]);
        let capture = Arc::new(Capture(Mutex::new(Vec::new())));
        nest_common::Logger::overrideLogger(Some(capture.clone()));
        assert_eq!(
            Injector::getTokenName(&InjectionToken::Symbol(9), &module),
            "Symbol(9)"
        );
        assert_eq!(
            Injector::getTokenName(&InjectionToken::named("app::db"), &module),
            "app::db"
        );
        Injector::printResolvingDependenciesLog(&token, &host, &module);
        Injector::printLookingForProviderLog(&token, &module);
        Injector::printFoundInModuleLog(&token, &module);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| injector.warnOnMissingDecoratorMetadata(&host));
            }
        });
        let entries = capture.0.lock().unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(
            entries[0],
            "Resolving dependency Database in the Database provider (alias)"
        );
        assert_eq!(entries[1], "Looking for Database in Orders");
        assert_eq!(entries[2], "Found Database in Orders");
        assert!(entries[3].contains("Database::new parameter 2"));
    }
}
