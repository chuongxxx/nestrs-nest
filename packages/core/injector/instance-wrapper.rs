use super::module::{ModuleEditLease, ModuleGraphBinding};
use super::settlement_signal::SettlementSignal;
use crate::injector::constants::STATIC_CONTEXT;
use crate::inspector::uuid_factory::UuidFactory;
use std::any::TypeId;
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex, RwLock, Weak,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

pub const INSTANCE_METADATA_SYMBOL: &str = "instance_metadata:cache";
pub const INSTANCE_ID_SYMBOL: &str = "instance_metadata:id";

pub use nest_common::contracts::instance::{InjectionToken, Instance, Scope};
#[derive(Clone, Debug)]
pub struct HostComponentInfo {
    pub token: InjectionToken,
    pub isTreeDurable: bool,
}
type ParentResolver = Arc<dyn Fn(&HostComponentInfo) -> ContextId + Send + Sync>;
type SlotKey = (u64, Option<String>);
pub(crate) struct ContextInner {
    slots: Mutex<indexmap::IndexMap<SlotKey, InstanceHost>>,
    payload: RwLock<Option<Instance>>,
    getParent: RwLock<Option<(ParentResolver, bool)>>,
}
#[derive(Clone)]
pub struct ContextId {
    pub id: u64,
    pub(crate) inner: Arc<ContextInner>,
}
impl std::fmt::Debug for ContextId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContextId")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
impl PartialEq for ContextId {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}
impl Eq for ContextId {}
impl std::hash::Hash for ContextId {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        std::hash::Hash::hash(&(Arc::as_ptr(&self.inner) as usize), h);
    }
}
static CONTEXT_SEQUENCE: AtomicU64 = AtomicU64::new(2);
impl ContextId {
    pub(crate) fn static_context() -> Self {
        Self::with_id(1)
    }
    pub fn new() -> Self {
        Self::with_id(
            CONTEXT_SEQUENCE
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .expect("context identifier exhausted"),
        )
    }
    fn with_id(id: u64) -> Self {
        Self {
            id,
            inner: Arc::new(ContextInner {
                slots: Mutex::new(indexmap::IndexMap::new()),
                payload: RwLock::new(None),
                getParent: RwLock::new(None),
            }),
        }
    }
    pub fn payload(&self) -> Option<Instance> {
        self.inner.payload.read().unwrap().clone()
    }
    pub fn set_payload(&self, payload: Option<Instance>) {
        let old = std::mem::replace(&mut *self.inner.payload.write().unwrap(), payload);
        drop(old);
    }
    pub fn set_parent_resolver(&self, resolver: Option<ParentResolver>) {
        // Existing native tenant resolvers assume they only receive durable hosts.
        let old = std::mem::replace(&mut *self.inner.getParent.write().unwrap(),
            resolver.map(|resolve| (resolve, false)));
        drop(old);
    }
    pub(crate) fn set_strategy_resolver(&self, resolve: ParentResolver) {
        let old = self.inner.getParent.write().unwrap().replace((resolve, true));
        drop(old);
    }
    pub fn getParent(&self, info: &HostComponentInfo) -> Option<Self> {
        let (resolve, all_hosts) = self.inner.getParent.read().unwrap().clone()?;
        (all_hosts || info.isTreeDurable).then(|| resolve(info))
    }
}
impl Default for ContextId {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Default)]
pub struct InstancePerContext {
    pub instance: Option<Instance>,
    pub isResolved: bool,
    pub isPending: bool,
    pub settlementSignal: Option<Arc<SettlementSignal>>,
    pub isConstructorCalled: bool,
    /// Internal deferred dependency replay plan. Edges are weak so a request
    /// context never owns itself through an instance or a pending plan.
    #[doc(hidden)]
    pub deferredLoads: Vec<super::injector::DeferredLoad>,
    /// Shared failure marker for this host generation, not the wrapper token.
    #[doc(hidden)]
    pub deferredState: Arc<super::injector::DeferredState>,
}
pub type InstanceHost = Arc<Mutex<InstancePerContext>>;
fn host(value: InstancePerContext) -> InstanceHost {
    Arc::new(Mutex::new(value))
}

/// A typed factory descriptor. A Rust type cannot be instantiated by reflection.
/// The prototype factory is explicitly supplied for providers that can construct
/// a safe placeholder. Most Rust classes do not have a valid uninitialised value.
pub use nest_common::contracts::instance::{InjectionFuture, ProviderFactory};
pub type PropertySetter =
    Arc<dyn Fn(&Instance, Option<Instance>) -> Result<(), String> + Send + Sync>;
/// A typed deferred reference. Unlike JavaScript forwardRef, this never exposes
/// an uninitialised Rust object or blocks a constructor waiting on itself.
/// Scoped references are bound to an exact host, not to a numeric context ID.
#[derive(Clone)]
pub(crate) struct ForwardHost {
    context: Weak<ContextInner>,
    context_id: u64,
    inquirer_id: Option<String>,
    host: Weak<Mutex<InstancePerContext>>,
}
impl ForwardHost {
    pub(crate) fn new(
        context: &ContextId,
        inquirer_id: Option<String>,
        host: &InstanceHost,
    ) -> Self {
        Self {
            context: Arc::downgrade(&context.inner),
            context_id: context.id,
            inquirer_id,
            host: Arc::downgrade(host),
        }
    }
    pub(crate) fn context(&self) -> Option<ContextId> {
        Some(ContextId {
            id: self.context_id,
            inner: self.context.upgrade()?,
        })
    }
    pub(crate) fn live_host(&self, wrapper: &InstanceWrapper) -> Option<InstanceHost> {
        let context = self.context()?;
        let host = self.host.upgrade()?;
        let current = wrapper.lookup(&context, self.inquirer_id.as_deref())?;
        Arc::ptr_eq(&host, &current).then_some(host)
    }
    pub(crate) fn inquirer_id(&self) -> Option<&str> {
        self.inquirer_id.as_deref()
    }
}
/// A synchronous, nonblocking reference to an initialized provider.
pub struct ForwardRef<T> {
    target: Weak<InstanceWrapper>,
    host: Option<ForwardHost>,
    marker: std::marker::PhantomData<fn() -> T>,
}
impl<T: Send + Sync + 'static> ForwardRef<T> {
    pub fn get(&self) -> Result<Arc<T>, String> {
        let wrapper = self
            .target
            .upgrade()
            .ok_or("forwardRef target has been dropped")?;
        let _graph = wrapper.tryGraphRead()?;
        if wrapper.isDetached() {
            return Err("forwardRef target was detached".into());
        }
        let host = match &self.host {
            Some(bound) => bound
                .live_host(&wrapper)
                .ok_or("forwardRef context or instance host expired")?,
            None => wrapper.getInstanceByContextId(&STATIC_CONTEXT, None),
        };
        let slot = host.lock().unwrap();
        if let Some(error) = slot.deferredState.failure() {
            return Err(error);
        }
        if !slot.isResolved {
            return Err("forwardRef target is not initialized; resolve after bootstrap".into());
        }
        let instance = if let Some(bound) = &self.host {
            let context = bound.context().ok_or("forwardRef context expired")?;
            wrapper
                .with_current_slot(&context, bound.inquirer_id(), &host, || {
                    slot.instance.clone()
                })
                .ok_or("forwardRef target was invalidated")?
        } else {
            slot.instance.clone()
        };
        instance
            .ok_or_else(|| "forwardRef target has no instance".to_owned())?
            .downcast::<T>()
            .map_err(|_| "forwardRef target type mismatch".into())
    }
}
impl<T> Clone for ForwardRef<T> {
    fn clone(&self) -> Self {
        Self {
            target: self.target.clone(),
            host: self.host.clone(),
            marker: std::marker::PhantomData,
        }
    }
}
type DeferredFactory =
    Arc<dyn Fn(Weak<InstanceWrapper>, Option<ForwardHost>) -> Instance + Send + Sync>;
#[derive(Clone)]
pub struct DependencySpec {
    pub token: InjectionToken,
    pub optional: bool,
    /// Distinguish an explicit Inject attribute from type inference even
    /// when both resolve to the same token.
    pub(crate) self_declared: bool,
    pub(crate) property_symbol: Option<u64>,
    pub(crate) deferred: Option<DeferredFactory>,
}
impl DependencySpec {
    pub fn required(token: InjectionToken) -> Self {
        Self {
            token,
            optional: false,
            self_declared: false,
            property_symbol: None,
            deferred: None,
        }
    }
    pub fn optional(token: InjectionToken) -> Self {
        Self {
            token,
            optional: true,
            self_declared: false,
            property_symbol: None,
            deferred: None,
        }
    }
    pub fn forwardRef<T: Send + Sync + 'static>(token: InjectionToken) -> Self {
        Self {
            token,
            optional: false,
            self_declared: false,
            property_symbol: None,
            deferred: Some(Arc::new(|target, host| {
                Arc::new(ForwardRef::<T> {
                    target,
                    host,
                    marker: std::marker::PhantomData,
                })
            })),
        }
    }
    pub fn optionalForwardRef<T: Send + Sync + 'static>(token: InjectionToken) -> Self {
        let mut spec = Self::forwardRef::<T>(token);
        spec.optional = true;
        spec
    }
    /// The key string is a diagnostic label when the field is symbol-keyed.
    pub fn withPropertySymbol(mut self, symbol: u64) -> Self {
        self.property_symbol = Some(symbol);
        self
    }
    pub fn selfDeclared(mut self) -> Self {
        self.self_declared = true;
        self
    }
    pub fn isForwardRef(&self) -> bool {
        self.deferred.is_some()
    }
}
#[derive(Clone)]
pub struct PropertyDependencySpec {
    pub key: String,
    pub dependency: DependencySpec,
    pub setter: PropertySetter,
}
#[derive(Clone)]
pub struct NativeConstructor {
    pub dependencies: Vec<DependencySpec>,
    pub properties: Vec<PropertyDependencySpec>,
    pub factory: ProviderFactory,
}
impl NativeConstructor {
    /// A composed child owns an Arc to the constructed parent. Keep the
    /// original injection tokens and optional flags, including property setters.
    pub fn inherited<P, C>(mut self) -> Self
    where
        P: Send + Sync + 'static,
        C: From<Arc<P>> + AsRef<Arc<P>> + Send + Sync + 'static,
    {
        let construct = self.factory;
        self.factory = Arc::new(move |args| {
            let pending = construct(args);
            Box::pin(async move {
                let parent = pending.await?.downcast::<P>()
                    .map_err(|_| "inherited constructor returned the wrong type".to_owned())?;
                Ok(Arc::new(C::from(parent)) as Instance)
            })
        });
        for property in &mut self.properties {
            let setter = property.setter.clone();
            property.setter = Arc::new(move |target, value| {
                let child = target.downcast_ref::<C>().ok_or("invalid constructor target")?;
                let parent: Arc<P> = child.as_ref().clone();
                setter(&(parent as Instance), value)
            });
        }
        self
    }
    pub fn sync<F>(dependencies: Vec<DependencySpec>, factory: F) -> Self
    where
        F: Fn(Vec<Option<Instance>>) -> Result<Instance, String> + Send + Sync + 'static,
    {
        Self {
            dependencies,
            properties: Vec::new(),
            factory: Arc::new(move |args| {
                let result = factory(args);
                Box::pin(async move { result })
            }),
        }
    }
}
pub type PrototypeFactory = Arc<dyn Fn() -> Instance + Send + Sync>;
#[derive(Clone)]
pub enum Metatype {
    Class {
        type_id: TypeId,
        prototype: Option<PrototypeFactory>,
    },
    Factory,
}
#[derive(Clone)]
pub struct InstanceWrapperMetadata {
    pub name: String,
    pub token: InjectionToken,
    pub scope: Scope,
    pub durable: Option<bool>,
    pub metatype: Option<Metatype>,
    pub inject: Option<Vec<InjectionToken>>,
    pub isAlias: bool,
    pub hostName: String,
    pub id: Option<String>,
    pub instance: InstancePerContext,
}
impl InstanceWrapperMetadata {
    pub fn new(token: InjectionToken, name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            token,
            scope: Scope::DEFAULT,
            durable: None,
            metatype: None,
            inject: None,
            isAlias: false,
            hostName: String::new(),
            id: None,
            instance: InstancePerContext::default(),
        }
    }
}
#[derive(Clone)]
pub enum Provider {
    Class {
        metatype: Metatype,
        scope: Scope,
        durable: Option<bool>,
    },
    Value(Instance),
    Factory {
        inject: Vec<InjectionToken>,
    },
    Existing(InjectionToken),
}
/// Bootstrap-time provider replacement. Metadata alone cannot represent a Rust
/// constructor or factory. Use the native provider descriptor (or this builder)
/// to replace the callable as well. A metadata-only replacement deliberately
/// clears the former callable rather than accidentally invoking the old class.
#[derive(Clone)]
pub struct ProviderOverride {
    provider: Provider,
    constructor: Option<NativeConstructor>,
    lifecycle: crate::hooks::NativeLifecycle,
    metadata: Vec<crate::interfaces::module_definition_interface::NativeMetadataEntry>,
}
impl From<Provider> for ProviderOverride {
    fn from(provider: Provider) -> Self {
        Self {
            provider,
            constructor: None,
            lifecycle: Default::default(),
            metadata: Vec::new(),
        }
    }
}
impl From<crate::interfaces::NativeProvider> for ProviderOverride {
    fn from(provider: crate::interfaces::NativeProvider) -> Self {
        Self {
            provider: provider.registration.provider,
            constructor: provider.constructor,
            lifecycle: provider.lifecycle,
            metadata: provider.metadata,
        }
    }
}
impl ProviderOverride {
    pub fn with_constructor(mut self, constructor: NativeConstructor) -> Self {
        self.constructor = Some(constructor);
        self
    }
    pub fn with_lifecycle(mut self, lifecycle: crate::hooks::NativeLifecycle) -> Self {
        self.lifecycle = lifecycle;
        self
    }
}
#[derive(Clone)]
pub struct PropertyMetadata {
    pub symbol: Option<u64>,
    pub key: String,
    pub wrapper: Arc<InstanceWrapper>,
}
#[derive(Clone)]
enum DependencyRef {
    Strong(Arc<InstanceWrapper>),
    BackEdge(Weak<InstanceWrapper>),
}
impl DependencyRef {
    fn upgrade(&self) -> Option<Arc<InstanceWrapper>> {
        match self {
            Self::Strong(w) => Some(w.clone()),
            Self::BackEdge(w) => w.upgrade(),
        }
    }
    fn points_to(&self, wrapper: &Arc<InstanceWrapper>) -> bool {
        match self {
            Self::Strong(w) => Arc::ptr_eq(w, wrapper),
            Self::BackEdge(w) => w.as_ptr() == Arc::as_ptr(wrapper),
        }
    }
}
static GRAPH_MUTATION: Mutex<()> = Mutex::new(());
#[derive(Clone, Default)]
struct InstanceMetadataStore {
    dependencies: Vec<Option<DependencyRef>>,
    properties: Vec<((Option<u64>, String), DependencyRef)>,
    enhancers: Vec<DependencyRef>,
}
#[derive(Clone)]
struct Configuration {
    scope: Scope,
    durable: Option<bool>,
    metatype: Option<Metatype>,
    inject: Option<Vec<InjectionToken>>,
    isAlias: bool,
    native_metadata: Vec<crate::interfaces::module_definition_interface::NativeMetadataEntry>,
}
/// Scanner-only descriptor changes, not an instance/cache snapshot. Captured
/// before reflection; providers must not run during structural registration. Existing dependency graph links are restored on failure.
pub(crate) struct WrapperScanSnapshot {
    config: Configuration,
    subtype: Option<crate::constants::EnhancerSubtype>,
    constructor: Option<NativeConstructor>,
    lifecycle: crate::hooks::NativeLifecycle,
    metadata: InstanceMetadataStore,
}
static WRAPPER_SEQUENCE: AtomicU64 = AtomicU64::new(1);
pub struct InstanceWrapper {
    graph_binding: Option<Arc<ModuleGraphBinding>>,
    pub name: String,
    pub token: InjectionToken,
    hostName: String,
    id: String,
    identity: u64,
    reported_request: AtomicBool,
    reported_durable: AtomicBool,
    config: RwLock<Configuration>,
    enhancer_subtype: RwLock<Option<crate::constants::EnhancerSubtype>>,
    staticSlots: Mutex<indexmap::IndexMap<Option<String>, InstanceHost>>,
    contexts: Mutex<HashMap<usize, Weak<ContextInner>>>,
    metadata: RwLock<InstanceMetadataStore>,
    parents: Mutex<HashMap<u64, Weak<InstanceWrapper>>>,
    hierarchyLevel: AtomicUsize,
    // Encodes elapsed nanoseconds + 1; zero means no successful construction.
    initTimeNanos: AtomicU64,
    detached: AtomicBool,
    rootInquirer: RwLock<Option<Weak<InstanceWrapper>>>,
    nativeConstructor: RwLock<Option<NativeConstructor>>,
    lifecycle: RwLock<crate::hooks::NativeLifecycle>,
}

impl InstanceWrapper {
    pub fn new(metadata: InstanceWrapperMetadata) -> Arc<Self> {
        Self::new_bound(metadata, None)
    }
    pub(crate) fn new_bound(
        metadata: InstanceWrapperMetadata,
        graph_binding: Option<Arc<ModuleGraphBinding>>,
    ) -> Arc<Self> {
        let id = metadata.id.clone().unwrap_or_else(|| {
            Self::generateUuid(&metadata.name, &metadata.hostName)
        });
        let identity = WRAPPER_SEQUENCE
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .expect("wrapper identifier exhausted");
        if metadata.inject.is_none()
            && let Some(Metatype::Class { type_id, .. }) = &metadata.metatype
        {
            crate::helpers::class_ref_registry::registerClassRef(*type_id, *type_id);
        }
        let staticSlots = indexmap::IndexMap::from([(None, host(metadata.instance))]);
        Arc::new(Self {
            graph_binding,
            name: metadata.name,
            token: metadata.token,
            hostName: metadata.hostName,
            id,
            identity,
            reported_request: AtomicBool::new(false),
            reported_durable: AtomicBool::new(false),
            config: RwLock::new(Configuration {
                scope: metadata.scope,
                durable: metadata.durable,
                metatype: metadata.metatype,
                inject: metadata.inject,
                isAlias: metadata.isAlias,
                native_metadata: Vec::new(),
            }),
            enhancer_subtype: RwLock::new(None),
            staticSlots: Mutex::new(staticSlots),
            contexts: Mutex::new(HashMap::new()),
            metadata: RwLock::new(InstanceMetadataStore::default()),
            parents: Mutex::new(HashMap::new()),
            hierarchyLevel: AtomicUsize::new(0),
            initTimeNanos: AtomicU64::new(0),
            detached: AtomicBool::new(false),
            rootInquirer: RwLock::new(None),
            nativeConstructor: RwLock::new(None),
            lifecycle: RwLock::new(crate::hooks::NativeLifecycle::default()),
        })
    }
    pub fn tryGraphRead(&self) -> Result<Option<super::container::GraphReadGuard>, String> {
        match &self.graph_binding {
            Some(binding) => binding.read(),
            None => Ok(None),
        }
    }
    fn edit_lease(&self) -> Result<Option<ModuleEditLease<'_>>, String> {
        self.graph_binding
            .as_ref()
            .map(|binding| binding.edit())
            .transpose()
    }
    fn connect_config_dependency(&self, dependency: &Self) -> Result<(), String> {
        match (&self.graph_binding, &dependency.graph_binding) {
            (Some(left), Some(right)) => ModuleGraphBinding::connect(left, right),
            (Some(binding), None) | (None, Some(binding)) if binding.managed() => {
                Err("cannot link a standalone wrapper to a managed wrapper by configuration".into())
            }
            _ => Ok(()),
        }
    }
    fn require_edit(&self) -> Option<ModuleEditLease<'_>> {
        self.edit_lease()
            .expect("managed wrapper graph edit rejected; use tryEdit for a fallible API")
    }
    /// Synchronous descriptor edit; never use this for request-local instance
    /// slots or for dependency cache publication by the Injector.
    pub fn tryEdit<T>(&self, edit: impl FnOnce(&Self) -> T) -> Result<T, String> {
        let _lease = self.edit_lease()?;
        Ok(edit(self))
    }
    pub(crate) fn scan_snapshot(&self) -> WrapperScanSnapshot {
        WrapperScanSnapshot {
            config: self.config.read().unwrap().clone(),
            subtype: self.enhancer_subtype(),
            constructor: self.native_constructor(),
            lifecycle: self.lifecycle(),
            metadata: self.metadata.read().unwrap().clone(),
        }
    }
    pub(crate) fn restore_scan_snapshot(self: &Arc<Self>, snapshot: WrapperScanSnapshot) {
        let _edit = self.require_edit();
        let old_config = std::mem::replace(&mut *self.config.write().unwrap(), snapshot.config);
        self.set_enhancer_subtype(snapshot.subtype);
        let old_constructor = std::mem::replace(
            &mut *self.nativeConstructor.write().unwrap(),
            snapshot.constructor,
        );
        self.set_lifecycle(snapshot.lifecycle);
        let (retired, previous, restored) = {
            let _graph = GRAPH_MUTATION.lock().unwrap();
            let retired =
                std::mem::replace(&mut *self.metadata.write().unwrap(), snapshot.metadata);
            let previous = retired
                .dependencies
                .iter()
                .flatten()
                .chain(retired.properties.iter().map(|(_, w)| w))
                .chain(retired.enhancers.iter())
                .filter_map(DependencyRef::upgrade)
                .collect::<Vec<_>>();
            let restored = self.getDependencyWrappers();
            for dependency in &previous {
                self.unlink_if_unreferenced(dependency);
            }
            for dependency in &restored {
                self.registerDependencyTreeParent(dependency);
            }
            (retired, previous, restored)
        };
        drop(previous);
        drop(restored);
        drop(old_constructor);
        drop(old_config);
        drop(retired);
    }
    /// Optional enhancer kind supplied by container registration.
    pub fn enhancer_subtype(&self) -> Option<crate::constants::EnhancerSubtype> {
        *self.enhancer_subtype.read().unwrap()
    }
    pub(crate) fn set_enhancer_subtype(&self, subtype: Option<crate::constants::EnhancerSubtype>) {
        let _edit = self.require_edit();
        *self.enhancer_subtype.write().unwrap() = subtype;
    }
    pub fn set_lifecycle(&self, lifecycle: crate::hooks::NativeLifecycle) {
        self.trySetLifecycle(lifecycle)
            .expect("wrapper lifecycle edit rejected");
    }
    pub fn trySetLifecycle(&self, lifecycle: crate::hooks::NativeLifecycle) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        let old = std::mem::replace(&mut *self.lifecycle.write().unwrap(), lifecycle);
        drop(old);
        Ok(())
    }
    pub fn lifecycle(&self) -> crate::hooks::NativeLifecycle {
        self.lifecycle.read().unwrap().clone()
    }
    pub fn set_native_constructor(&self, constructor: NativeConstructor) {
        self.trySetNativeConstructor(constructor)
            .expect("wrapper constructor edit rejected");
    }
    pub fn trySetNativeConstructor(&self, constructor: NativeConstructor) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        let old = self.nativeConstructor.write().unwrap().replace(constructor);
        drop(old);
        Ok(())
    }
    pub fn native_constructor(&self) -> Option<NativeConstructor> {
        self.nativeConstructor.read().unwrap().clone()
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn hierarchyLevel(&self) -> usize {
        self.hierarchyLevel.load(Ordering::Acquire)
    }
    pub fn set_hierarchyLevel(&self, level: usize) {
        self.hierarchyLevel.store(level, Ordering::Release);
    }
    /// Latest successful native construction duration. Per-wrapper diagnostic only;
    /// parallel request completions may update it independently.
    pub fn initTime(&self) -> Option<std::time::Duration> {
        self.initTimeNanos
            .load(Ordering::Acquire)
            .checked_sub(1)
            .map(std::time::Duration::from_nanos)
    }
    pub(crate) fn set_initTime(&self, elapsed: std::time::Duration) {
        let nanos = elapsed.as_nanos().min((u64::MAX - 1) as u128) as u64;
        self.initTimeNanos.store(nanos + 1, Ordering::Release);
    }
    /// Internal identity, distinct from the potentially deterministic graph ID.
    /// Use for runtime transient slots so snapshot IDs cannot alias live consumers.
    pub(crate) fn runtime_inquirer_id(&self) -> String {
        format!("runtime-{}", self.identity)
    }
    pub fn scope(&self) -> Scope {
        self.config.read().unwrap().scope
    }
    /// Only used while scanning APP_* aliases, before instance loading starts.
    pub(crate) fn set_alias_scope(&self, scope: Scope) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        let mut config = self.config.write().unwrap();
        if !config.isAlias {
            return Err("only an alias can inherit the global enhancer scope".into());
        }
        config.scope = scope;
        Ok(())
    }
    pub fn durable(&self) -> Option<bool> {
        self.config.read().unwrap().durable
    }
    pub fn isAlias(&self) -> bool {
        self.config.read().unwrap().isAlias
    }
    pub fn inject(&self) -> Option<Vec<InjectionToken>> {
        self.config.read().unwrap().inject.clone()
    }
    pub fn instance(&self) -> Option<Instance> {
        self.getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .instance
            .clone()
    }
    pub fn set_instance(&self, value: Instance) {
        self.trySetInstance(value)
            .expect("wrapper instance edit rejected");
    }
    pub fn trySetInstance(&self, value: Instance) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        self.setInstanceByContextId(
            &STATIC_CONTEXT,
            InstancePerContext {
                instance: Some(value),
                ..Default::default()
            },
            None,
        );
        Ok(())
    }
    /// Metadata belongs to the live registration, not the module's historical
    /// provider declaration or the injection token of a replaced class.
    pub(crate) fn set_native_metadata(
        &self,
        metadata: Vec<crate::interfaces::module_definition_interface::NativeMetadataEntry>,
    ) {
        let _edit = self.require_edit();
        let old = std::mem::replace(&mut self.config.write().unwrap().native_metadata, metadata);
        drop(old);
    }
    pub(crate) fn native_metadata_value(
        &self,
        key: &str,
        method: Option<&str>,
    ) -> Option<crate::services::reflector_service::MetadataValue> {
        self.config
            .read()
            .unwrap()
            .native_metadata
            .iter()
            .rev()
            .find(|entry| entry.key == key && entry.method.as_deref() == method)
            .map(|entry| entry.value.clone())
    }
    /// Prefer the actual instance class (including an explicit native class-ref
    /// mapping), falling back only to a real class metatype, never a DI token.
    pub(crate) fn metadata_class(&self) -> Option<TypeId> {
        self.lookup(&STATIC_CONTEXT, None)
            .and_then(|slot| slot.lock().unwrap().instance.clone())
            .as_ref()
            .map(crate::helpers::class_ref_registry::getClassRef)
            .or_else(|| match self.metatype() {
                Some(Metatype::Class { type_id, .. }) if !self.isNotMetatype() => Some(type_id),
                _ => None,
            })
    }
    pub fn class_ref(&self) -> Option<TypeId> {
        if let Some(Metatype::Class { type_id, .. }) = self.config.read().unwrap().metatype.clone()
        {
            return Some(type_id);
        }
        self.instance()
            .as_ref()
            .map(crate::helpers::class_ref_registry::getClassRef)
            .or({
                if let InjectionToken::Type(id) = self.token {
                    Some(id)
                } else {
                    None
                }
            })
    }
    pub fn metatype(&self) -> Option<Metatype> {
        self.config.read().unwrap().metatype.clone()
    }
    pub fn isNotMetatype(&self) -> bool {
        let config = self.config.read().unwrap();
        config.metatype.is_none() || config.inject.is_some()
    }
    pub fn isFactory(&self) -> bool {
        let config = self.config.read().unwrap();
        config.metatype.is_some() && config.inject.is_some()
    }
    pub fn isTransient(&self) -> bool {
        self.scope() == Scope::TRANSIENT
    }
    fn remember_context(&self, context: &ContextId) {
        let mut contexts = self.contexts.lock().unwrap();
        contexts.retain(|_, weak| weak.strong_count() != 0);
        contexts.insert(
            Arc::as_ptr(&context.inner) as usize,
            Arc::downgrade(&context.inner),
        );
    }
    pub(crate) fn lookup(
        &self,
        context: &ContextId,
        inquirer: Option<&str>,
    ) -> Option<InstanceHost> {
        let key = inquirer.map(str::to_owned);
        if *context == *STATIC_CONTEXT {
            self.staticSlots.lock().unwrap().get(&key).cloned()
        } else {
            context
                .inner
                .slots
                .lock()
                .unwrap()
                .get(&(self.identity, key))
                .cloned()
        }
    }
    fn insert_if_absent(
        &self,
        context: &ContextId,
        inquirer: Option<&str>,
        candidate: InstanceHost,
    ) -> InstanceHost {
        let key = inquirer.map(str::to_owned);
        // Keep the losing candidate alive until the slot lock is released.
        // Its prototype may own a user type whose Drop reenters this cache.
        let published = if *context == *STATIC_CONTEXT {
            self.staticSlots
                .lock()
                .unwrap()
                .entry(key)
                .or_insert_with(|| candidate.clone())
                .clone()
        } else {
            self.remember_context(context);
            context
                .inner
                .slots
                .lock()
                .unwrap()
                .entry((self.identity, key))
                .or_insert_with(|| candidate.clone())
                .clone()
        };
        drop(candidate);
        published
    }
    fn replace_slot(&self, context: &ContextId, inquirer: Option<&str>, value: InstanceHost) {
        let key = inquirer.map(str::to_owned);
        let old = if *context == *STATIC_CONTEXT {
            self.staticSlots.lock().unwrap().insert(key, value)
        } else {
            self.remember_context(context);
            context
                .inner
                .slots
                .lock()
                .unwrap()
                .insert((self.identity, key), value)
        };
        drop(old);
    }
    fn remove_slot(&self, context: &ContextId, inquirer: Option<&str>) {
        let key = inquirer.map(str::to_owned);
        let old = if *context == *STATIC_CONTEXT {
            self.staticSlots.lock().unwrap().shift_remove(&key)
        } else {
            context
                .inner
                .slots
                .lock()
                .unwrap()
                .shift_remove(&(self.identity, key))
        };
        drop(old);
    }
    /// Linearize a host update against replacement/removal of that cache slot.
    /// Caller may already hold the host mutex. The callback must not acquire
    /// another host/cache lock, run user code, or drop an application instance.
    pub(crate) fn with_current_slot<T>(
        &self,
        context: &ContextId,
        inquirer: Option<&str>,
        expected: &InstanceHost,
        publish: impl FnOnce() -> T,
    ) -> Option<T> {
        let key = inquirer.map(str::to_owned);
        let is_current = |current: Option<&InstanceHost>| {
            !self.isDetached() && current.is_some_and(|host| Arc::ptr_eq(host, expected))
        };
        if *context == *STATIC_CONTEXT {
            let slots = self.staticSlots.lock().unwrap();
            is_current(slots.get(&key)).then(publish)
        } else {
            let slots = context.inner.slots.lock().unwrap();
            is_current(slots.get(&(self.identity, key))).then(publish)
        }
    }
    /// Compare-and-remove a specific generation under the cache lock.
    /// A failed older load must never evict a replacement.
    pub(crate) fn remove_slot_if_same(
        &self,
        context: &ContextId,
        inquirer: Option<&str>,
        expected: &InstanceHost,
    ) {
        fn remove<K: std::hash::Hash + Eq>(
            slots: &mut indexmap::IndexMap<K, InstanceHost>,
            key: K,
            expected: &InstanceHost,
        ) -> Option<InstanceHost> {
            if slots
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, expected))
            {
                slots.shift_remove(&key)
            } else {
                None
            }
        }
        let key = inquirer.map(str::to_owned);
        let old = if *context == *STATIC_CONTEXT {
            remove(&mut self.staticSlots.lock().unwrap(), key, expected)
        } else {
            remove(
                &mut context.inner.slots.lock().unwrap(),
                (self.identity, key),
                expected,
            )
        };
        drop(old);
    }
    pub fn getInstanceByContextId(
        &self,
        contextId: &ContextId,
        inquirerId: Option<&str>,
    ) -> InstanceHost {
        // Observing a removed static slot must not resurrect it. Only a load
        // may install a new pending generation for retry.
        if *contextId == *STATIC_CONTEXT
            && !(self.isTransient() && inquirerId.is_some_and(|id| !id.is_empty()))
        {
            return self.lookup(contextId, None).unwrap_or_else(|| host(InstancePerContext {
                isResolved: true,
                ..Default::default()
            }));
        }
        if self.isTransient() && let Some(id) = inquirerId.filter(|id| !id.is_empty()) {
            return self.getInstanceByInquirerId(contextId, id);
        }
        if let Some(instance) = self.lookup(contextId, None) {
            return instance;
        }
        if self.isDependencyTreeStatic() {
            return self.getInstanceByContextId(&STATIC_CONTEXT, None);
        }
        self.insert_if_absent(contextId, None, self.make_unresolved_host())
    }
    pub(crate) fn host_for_load(&self, contextId: &ContextId, inquirerId: Option<&str>) -> InstanceHost {
        if self.isTransient()
            && let Some(inquirerId) = inquirerId.filter(|id| !id.is_empty())
        {
            return self.getInstanceByInquirerId(contextId, inquirerId);
        }
        if let Some(instance) = self.lookup(contextId, None) {
            return instance;
        }
        if *contextId == *STATIC_CONTEXT {
            return self.insert_if_absent(contextId, None, self.make_unresolved_host());
        }
        if self.isDependencyTreeStatic() {
            return self.host_for_load(&STATIC_CONTEXT, None);
        }
        self.insert_if_absent(contextId, None, self.make_unresolved_host())
    }
    pub fn getInstanceByInquirerId(&self, contextId: &ContextId, inquirerId: &str) -> InstanceHost {
        self.lookup(contextId, Some(inquirerId)).unwrap_or_else(|| {
            self.insert_if_absent(contextId, Some(inquirerId), self.make_unresolved_host())
        })
    }
    pub fn setInstanceByContextId(
        &self,
        contextId: &ContextId,
        value: InstancePerContext,
        inquirerId: Option<&str>,
    ) {
        if self.isTransient()
            && let Some(inquirerId) = inquirerId.filter(|id| !id.is_empty())
        {
            return self.setInstanceByInquirerId(contextId, inquirerId, value);
        }
        self.replace_slot(contextId, None, host(value));
    }
    pub fn setInstanceByInquirerId(
        &self,
        contextId: &ContextId,
        inquirerId: &str,
        value: InstancePerContext,
    ) {
        self.replace_slot(contextId, Some(inquirerId), host(value));
    }
    pub fn removeInstanceByContextId(&self, contextId: &ContextId, inquirerId: Option<&str>) {
        if self.isTransient()
            && let Some(inquirerId) = inquirerId.filter(|id| !id.is_empty())
        {
            return self.removeInstanceByInquirerId(contextId, inquirerId);
        }
        self.remove_slot(contextId, None);
    }
    pub fn removeInstanceByInquirerId(&self, contextId: &ContextId, inquirerId: &str) {
        self.remove_slot(contextId, Some(inquirerId));
    }
    pub fn getExistingInstancesByContextId(&self, contextId: &ContextId) -> Vec<InstanceHost> {
        // Nest visits the ordinary slot first, then live consumers in
        // registration order. Never create a host during inspection.
        if *contextId == *STATIC_CONTEXT {
            let slots = self.staticSlots.lock().unwrap();
            slots.get(&None).into_iter()
                .chain(slots.iter().filter_map(|(key, host)| key.as_ref().map(|_| host)))
                .cloned().collect()
        } else {
            let slots = contextId.inner.slots.lock().unwrap();
            slots.get(&(self.identity, None)).into_iter()
                .chain(slots.iter().filter_map(|((id, key), host)|
                    (*id == self.identity && key.is_some()).then_some(host)))
                .cloned().collect()
        }
    }
    // Caller holds GRAPH_MUTATION; keep upgraded weak back edges alive until
    // it releases that lock. Dropping the last Arc can execute user Drop code.
    fn dependency_ref(&self, wrapper: &Arc<Self>, retained: &mut Vec<Arc<Self>>) -> DependencyRef {
        let mut visited = HashSet::new();
        let mut stack = vec![wrapper.clone()];
        while let Some(current) = stack.pop() {
            let is_back_edge = current.identity == self.identity;
            if !is_back_edge && visited.insert(current.identity) {
                stack.extend(current.getDependencyWrappers());
            }
            retained.push(current);
            if is_back_edge {
                retained.append(&mut stack);
                return DependencyRef::BackEdge(Arc::downgrade(wrapper));
            }
        }
        DependencyRef::Strong(wrapper.clone())
    }
    // Called under GRAPH_MUTATION after the new edge has been published.
    // Compare pointers without upgrading a weak edge while a lock is held.
    fn unlink_if_unreferenced(&self, previous: &Arc<Self>) {
        let still_referenced = {
            let metadata = self.metadata.read().unwrap();
            metadata
                .dependencies
                .iter()
                .flatten()
                .chain(metadata.properties.iter().map(|(_, w)| w))
                .chain(metadata.enhancers.iter())
                .any(|w| w.points_to(previous))
        };
        if !still_referenced {
            previous.parents.lock().unwrap().remove(&self.identity);
        }
    }
    pub fn addCtorMetadata(self: &Arc<Self>, index: usize, wrapper: Arc<Self>) {
        if self.isDetached() || wrapper.isDetached() {
            return;
        }
        self.tryAddCtorMetadata(index, wrapper)
            .expect("wrapper dependency edit rejected");
    }
    pub fn tryAddCtorMetadata(
        self: &Arc<Self>,
        index: usize,
        wrapper: Arc<Self>,
    ) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        if self.isDetached() || wrapper.isDetached() {
            return Err("cannot link a detached wrapper".into());
        }
        self.connect_config_dependency(&wrapper)?;
        self.recordCtorMetadata(index, wrapper);
        Ok(())
    }
    pub(crate) fn recordCtorMetadata(self: &Arc<Self>, index: usize, wrapper: Arc<Self>) {
        let mut retained = Vec::new();
        let graph = GRAPH_MUTATION.lock().unwrap();
        if self.isDetached() {
            return;
        }
        if self
            .metadata
            .read()
            .unwrap()
            .dependencies
            .get(index)
            .and_then(Option::as_ref)
            .is_some_and(|entry| entry.points_to(&wrapper))
        {
            return;
        }
        let edge = self.dependency_ref(&wrapper, &mut retained);
        let old = {
            let mut metadata = self.metadata.write().unwrap();
            if metadata.dependencies.len() <= index {
                metadata.dependencies.resize_with(index + 1, || None);
            }
            // Avoid changing the ownership of an already published cycle edge.
            if metadata.dependencies[index]
                .as_ref()
                .is_some_and(|w| w.points_to(&wrapper))
            {
                return;
            }
            metadata.dependencies[index].replace(edge)
        };
        self.registerDependencyTreeParent(&wrapper);
        let previous = old.as_ref().and_then(DependencyRef::upgrade);
        if let Some(previous) = &previous {
            self.unlink_if_unreferenced(previous);
        }
        // Releasing a dependency can drop user-owned instances. Do not do it
        // while holding the global metadata mutation lock.
        drop(graph);
        drop(previous);
        drop(old);
    }
    pub(crate) fn removeCtorMetadata(&self, index: usize) {
        let graph = GRAPH_MUTATION.lock().unwrap();
        let old = self
            .metadata
            .write()
            .unwrap()
            .dependencies
            .get_mut(index)
            .and_then(Option::take);
        let previous = old.as_ref().and_then(DependencyRef::upgrade);
        if let Some(previous) = &previous {
            self.unlink_if_unreferenced(previous);
        }
        drop(graph);
        drop(previous);
        drop(old);
    }
    pub(crate) fn ctor_metadata_at(&self, index: usize) -> Option<Arc<Self>> {
        self.metadata
            .read()
            .unwrap()
            .dependencies
            .get(index)?
            .as_ref()?
            .upgrade()
    }
    pub(crate) fn property_metadata_at(&self, key: &str, symbol: Option<u64>) -> Option<Arc<Self>> {
        self.metadata
            .read()
            .unwrap()
            .properties
            .iter()
            .find(|((id, name), _)| *id == symbol && (symbol.is_some() || name == key))?
            .1
            .upgrade()
    }
    pub fn getCtorMetadata(&self) -> Vec<Option<Arc<Self>>> {
        self.metadata
            .read()
            .unwrap()
            .dependencies
            .iter()
            .map(|w| w.as_ref().and_then(DependencyRef::upgrade))
            .collect()
    }
    pub fn addPropertiesMetadata(self: &Arc<Self>, key: impl Into<String>, wrapper: Arc<Self>) {
        if self.isDetached() || wrapper.isDetached() {
            return;
        }
        self.tryAddPropertiesMetadata(key, wrapper)
            .expect("wrapper property edit rejected");
    }
    pub fn tryAddPropertiesMetadata(
        self: &Arc<Self>,
        key: impl Into<String>,
        wrapper: Arc<Self>,
    ) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        if self.isDetached() || wrapper.isDetached() {
            return Err("cannot link a detached wrapper".into());
        }
        self.connect_config_dependency(&wrapper)?;
        self.recordPropertiesMetadata(key, None, wrapper);
        Ok(())
    }
    pub(crate) fn recordPropertiesMetadata(
        self: &Arc<Self>,
        key: impl Into<String>,
        symbol: Option<u64>,
        wrapper: Arc<Self>,
    ) {
        let key = key.into();
        let matches_key = |(id, label): &(Option<u64>, String)| *id == symbol && (id.is_some() || *label == key);
        let mut retained = Vec::new();
        let graph = GRAPH_MUTATION.lock().unwrap();
        if self.isDetached() {
            return;
        }
        if self
            .metadata
            .read()
            .unwrap()
            .properties
            .iter()
            .any(|(existing, entry)| matches_key(existing) && entry.points_to(&wrapper))
        {
            return;
        }
        let edge = self.dependency_ref(&wrapper, &mut retained);
        let previous = {
            let mut metadata = self.metadata.write().unwrap();
            if let Some((_, old)) = metadata.properties.iter_mut().find(|(k, _)| matches_key(k)) {
                if old.points_to(&wrapper) {
                    return;
                }
                Some(std::mem::replace(old, edge))
            } else {
                metadata.properties.push(((symbol, key), edge));
                None
            }
        };
        self.registerDependencyTreeParent(&wrapper);
        let old_wrapper = previous.as_ref().and_then(DependencyRef::upgrade);
        if let Some(old) = &old_wrapper {
            self.unlink_if_unreferenced(old);
        }
        drop(graph);
        drop(old_wrapper);
        drop(previous);
    }
    pub(crate) fn removePropertiesMetadata(&self, key: &str, symbol: Option<u64>) {
        let graph = GRAPH_MUTATION.lock().unwrap();
        let old = {
            let mut metadata = self.metadata.write().unwrap();
            metadata
                .properties
                .iter()
                .position(|((id, name), _)| *id == symbol && (id.is_some() || name == key))
                .map(|index| metadata.properties.remove(index).1)
        };
        let previous = old.as_ref().and_then(DependencyRef::upgrade);
        if let Some(previous) = &previous {
            self.unlink_if_unreferenced(previous);
        }
        drop(graph);
        drop(previous);
        drop(old);
    }
    pub fn getPropertiesMetadata(&self) -> Vec<PropertyMetadata> {
        self.metadata
            .read()
            .unwrap()
            .properties
            .iter()
            .filter_map(|((symbol, key), w)| {
                Some(PropertyMetadata {
                    symbol: *symbol,
                    key: key.clone(),
                    wrapper: w.upgrade()?,
                })
            })
            .collect()
    }
    pub fn addEnhancerMetadata(self: &Arc<Self>, wrapper: Arc<Self>) {
        if self.isDetached() || wrapper.isDetached() {
            return;
        }
        self.tryAddEnhancerMetadata(wrapper)
            .expect("wrapper enhancer edit rejected");
    }
    pub fn tryAddEnhancerMetadata(self: &Arc<Self>, wrapper: Arc<Self>) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        self.connect_config_dependency(&wrapper)?;
        let mut retained = Vec::new();
        let _graph = GRAPH_MUTATION.lock().unwrap();
        if self.isDetached() || wrapper.isDetached() {
            return Err("wrapper was detached".into());
        }
        let edge = self.dependency_ref(&wrapper, &mut retained);
        self.metadata.write().unwrap().enhancers.push(edge);
        self.registerDependencyTreeParent(&wrapper);
        Ok(())
    }
    pub fn getEnhancersMetadata(&self) -> Vec<Arc<Self>> {
        self.metadata
            .read()
            .unwrap()
            .enhancers
            .iter()
            .filter_map(DependencyRef::upgrade)
            .collect()
    }
    pub fn introspectDepsAttribute(
        &self,
        callback: &mut impl FnMut(&[Arc<Self>], &mut HashSet<u64>) -> bool,
        lookupRegistry: &mut HashSet<u64>,
    ) -> bool {
        let mut path = lookupRegistry.clone();
        if !path.insert(self.identity) {
            return false;
        }
        let (dependencies, properties, enhancers) = {
            let m = self.metadata.read().unwrap();
            (
                m.dependencies
                    .iter()
                    .filter_map(|w| w.as_ref()?.upgrade())
                    .collect::<Vec<_>>(),
                m.properties
                    .iter()
                    .filter_map(|(_, w)| w.upgrade())
                    .collect::<Vec<_>>(),
                m.enhancers
                    .iter()
                    .filter_map(DependencyRef::upgrade)
                    .collect::<Vec<_>>(),
            )
        };
        [&dependencies, &properties, &enhancers]
            .into_iter()
            .any(|c| !c.is_empty() && callback(c, &mut path.clone()))
    }
    // The upstream cache is replaced by a bounded-stack, visited-set traversal.
    // No cached answer can outlive a metadata update. Graph mutation is a
    // bootstrap operation; traversal does not promise a transaction snapshot
    // when a caller concurrently changes the graph.
    pub fn isDependencyTreeStatic(&self) -> bool {
        if self.scope() == Scope::REQUEST {
            self.printIntrospectedAsRequestScoped();
            return false;
        }
        let mut visited = HashSet::from([self.identity]);
        let mut stack = self.getDependencyWrappers();
        while let Some(wrapper) = stack.pop() {
            if !visited.insert(wrapper.identity) {
                continue;
            }
            if wrapper.scope() == Scope::REQUEST {
                self.printIntrospectedAsRequestScoped();
                return false;
            }
            stack.extend(wrapper.getDependencyWrappers());
        }
        true
    }
    pub fn isDependencyTreeDurable(&self) -> bool {
        // Explicit REQUEST scope is a boundary, as in upstream. Its declared
        // durability wins even if its own dependencies are not durable.
        // For other scopes: at least one reachable request boundary, and
        // every reachable request boundary must be durable. One graph walk
        // replaces repeated static-tree scans along each dependency branch.
        if self.scope() == Scope::REQUEST {
            let durable = self.durable().unwrap_or(false);
            if durable {
                self.printIntrospectedAsDurable();
            }
            return durable;
        }
        let mut found_durable = false;
        let mut visited = HashSet::from([self.identity]);
        let mut stack = self.getDependencyWrappers();
        while let Some(wrapper) = stack.pop() {
            if !visited.insert(wrapper.identity) {
                continue;
            }
            if wrapper.scope() == Scope::REQUEST {
                if !wrapper.durable().unwrap_or(false) {
                    return false;
                }
                found_durable = true;
                continue;
            }
            stack.extend(wrapper.getDependencyWrappers());
        }
        if found_durable {
            self.printIntrospectedAsDurable();
        }
        found_durable
    }
    pub fn cloneStaticInstance(&self, contextId: &ContextId) -> InstanceHost {
        let staticInstance = self.getInstanceByContextId(&STATIC_CONTEXT, None);
        if self.isDependencyTreeStatic() {
            return staticInstance;
        }
        let candidate = self.make_unresolved_host();
        self.replace_slot(contextId, None, candidate.clone());
        candidate
    }
    pub fn cloneTransientInstance(&self, contextId: &ContextId, inquirerId: &str) -> InstanceHost {
        let candidate = self.make_unresolved_host();
        self.replace_slot(contextId, Some(inquirerId), candidate.clone());
        candidate
    }
    fn make_unresolved_host(&self) -> InstanceHost {
        host(InstancePerContext {
            instance: self.prototype(),
            ..Default::default()
        })
    }
    fn prototype(&self) -> Option<Instance> {
        let (type_id, factory) = {
            let config = self.config.read().unwrap();
            match (&config.metatype, &config.inject) {
                (
                    Some(Metatype::Class {
                        type_id,
                        prototype: Some(factory),
                    }),
                    None,
                ) => (*type_id, factory.clone()),
                _ => return None,
            }
        };
        let value = factory();
        (value.as_ref().type_id() == type_id).then_some(value)
    }
    pub fn createPrototype(&self, contextId: &ContextId) -> Option<Instance> {
        if !self.isNewable()
            || self
                .getInstanceByContextId(contextId, None)
                .lock()
                .unwrap()
                .isResolved
        {
            return None;
        }
        self.prototype()
    }
    pub fn isInRequestScope(&self, contextId: &ContextId, inquirer: Option<&Self>) -> bool {
        !self.isDependencyTreeStatic()
            && *contextId != *STATIC_CONTEXT
            && (!self.isTransient() || inquirer.is_some())
    }
    pub fn isLazyTransient(&self, contextId: &ContextId, inquirer: Option<&Self>) -> bool {
        self.isDependencyTreeStatic()
            && *contextId != *STATIC_CONTEXT
            && self.isTransient()
            && inquirer.is_some_and(|w| !w.isDependencyTreeStatic())
    }
    pub fn isExplicitlyRequested(&self, contextId: &ContextId, inquirer: Option<&Self>) -> bool {
        self.isDependencyTreeStatic()
            && *contextId != *STATIC_CONTEXT
            && inquirer.is_some_and(|w| std::ptr::eq(w, self) || w.isTransient())
    }
    pub fn isStatic(
        &self,
        contextId: &ContextId,
        inquirer: Option<&Self>,
        rootInquirer: Option<&Self>,
    ) -> bool {
        if !self.isDependencyTreeStatic() || *contextId != *STATIC_CONTEXT {
            return false;
        }
        if !self.isTransient() {
            return true;
        }
        if inquirer.is_some_and(|w| !w.isDependencyTreeStatic()) {
            return false;
        }
        inquirer.is_some_and(|w| !w.isTransient())
            || rootInquirer.is_some_and(|w| !w.isTransient())
            || (inquirer.is_some_and(Self::isTransient) && rootInquirer.is_none())
    }
    pub fn isDetached(&self) -> bool {
        self.detached.load(Ordering::Acquire)
    }
    pub fn detachFromDependencies(&self) {
        self.tryDetachFromDependencies()
            .expect("wrapper detach rejected");
    }
    pub fn tryDetachFromDependencies(&self) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        let dependencies = {
            let _graph = GRAPH_MUTATION.lock().unwrap();
            self.detached.store(true, Ordering::Release);
            let dependencies = self.getDependencyWrappers();
            for dependency in &dependencies {
                dependency.parents.lock().unwrap().remove(&self.identity);
            }
            dependencies
        };
        Self::removeTransientInstancesOf(dependencies, self);
        Ok(())
    }
    pub fn getDependents(&self) -> Vec<Arc<Self>> {
        let mut stack = self
            .parents
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        let mut seen = HashSet::new();
        let mut result = Vec::new();
        while let Some(w) = stack.pop() {
            if !seen.insert(w.identity) {
                continue;
            }
            stack.extend(w.parents.lock().unwrap().values().filter_map(Weak::upgrade));
            result.push(w);
        }
        result
    }
    pub fn attachRootInquirer(&self, inquirer: Arc<Self>) {
        if self.isTransient() {
            // Read the inquirer before taking our own write lock: self-inquiry
            // is valid and must not attempt to reenter that same RwLock.
            let root = inquirer.getRootInquirer().unwrap_or(inquirer);
            *self.rootInquirer.write().unwrap() = Some(Arc::downgrade(&root));
        }
    }
    pub fn getRootInquirer(&self) -> Option<Arc<Self>> {
        self.rootInquirer.read().unwrap().as_ref()?.upgrade()
    }
    pub fn getStaticTransientInstances(&self) -> Vec<InstanceHost> {
        let slots = self
            .staticSlots
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(key, value)| key.as_ref().map(|_| value.clone()))
            .collect::<Vec<_>>();
        slots
            .into_iter()
            .filter(|slot| slot.lock().unwrap().isConstructorCalled)
            .collect()
    }
    /// Replaces provider metadata and, when supplied, the executable native
    /// descriptor. Like upstream testing overrides this is a pre-load operation,
    /// not a transactional hot-swap of a provider serving active requests.
    pub fn mergeWith(&self, replacement: impl Into<ProviderOverride>) {
        self.tryMergeWith(replacement)
            .expect("wrapper override rejected");
    }
    pub fn tryMergeWith(&self, replacement: impl Into<ProviderOverride>) -> Result<(), String> {
        let _edit = self.edit_lease()?;
        let ProviderOverride {
            provider,
            constructor,
            lifecycle,
            metadata,
        } = replacement.into();
        if matches!(&provider, Provider::Existing(_)) {
            return Ok(()); // unsupported override, preserve the original alias descriptor
        }
        // Override is a configuration operation, not a live hot swap. Remove
        // stale slots (including old request/transient generations) before
        // changing scope so lookup cannot resurrect a replaced provider.
        self.invalidate_instances("provider descriptor replaced");
        self.clear_resolved_dependencies();
        {
            self.initTimeNanos.store(0, Ordering::Release);
            let (constructor, lifecycle) = match &provider {
                Provider::Value(_) => (None, lifecycle),
                _ => (constructor, lifecycle),
            };
            let old = std::mem::replace(&mut *self.nativeConstructor.write().unwrap(), constructor);
            drop(old);
            self.set_lifecycle(lifecycle);
        }
        let old_config = {
            let mut config = self.config.write().unwrap();
            let old_config = config.clone();
            match &provider {
                Provider::Value(_) => {
                    config.scope = Scope::DEFAULT;
                    config.durable = None;
                    config.metatype = None;
                    config.inject = None;
                }
                Provider::Class {
                    metatype,
                    scope,
                    durable,
                } => {
                    config.metatype = Some(metatype.clone());
                    config.inject = None;
                    config.scope = *scope;
                    config.durable = *durable;
                }
                Provider::Factory { inject } => {
                    config.metatype = Some(Metatype::Factory);
                    config.inject = Some(inject.clone());
                }
                Provider::Existing(_) => { /* Nest mergeWith doesn't override useExisting. */ }
            }
            config.isAlias = false;
            config.native_metadata = metadata;
            old_config
        };
        drop(old_config);
        if let Provider::Class {
            metatype: Metatype::Class { type_id, .. },
            ..
        } = &provider
        {
            crate::helpers::class_ref_registry::registerClassRef(*type_id, *type_id);
        }
        match provider {
            Provider::Value(value) => self.setInstanceByContextId(
                &STATIC_CONTEXT,
                InstancePerContext {
                    instance: Some(value),
                    isResolved: true,
                    ..Default::default()
                },
                None,
            ),
            Provider::Class { .. } | Provider::Factory { .. } => self.resetStaticInstance(),
            Provider::Existing(_) => unreachable!(),
        }
        Ok(())
    }
    fn clear_resolved_dependencies(&self) {
        let (retired, previous) = {
            let _graph = GRAPH_MUTATION.lock().unwrap();
            let mut metadata = self.metadata.write().unwrap();
            let retired = (
                std::mem::take(&mut metadata.dependencies),
                std::mem::take(&mut metadata.properties),
            );
            drop(metadata);
            let previous = retired
                .0
                .iter()
                .flatten()
                .chain(retired.1.iter().map(|(_, edge)| edge))
                .filter_map(DependencyRef::upgrade)
                .collect::<Vec<_>>();
            for dependency in &previous {
                self.unlink_if_unreferenced(dependency);
            }
            (retired, previous)
        };
        drop(previous);
        drop(retired);
    }
    // Failed lazy initialization of a preregistered, not-ready module
    // must not reuse a constructed instance that depended on an evicted module.
    // Keep value registrations; retry the class/factory/alias construction.
    pub(crate) fn invalidate_unready_instances(&self) {
        if self.metatype().is_none() {
            return;
        }
        self.invalidate_instances("lazy initialization rolled back");
    }
    fn invalidate_instances(&self, reason: &str) {
        let mut retired = std::mem::take(&mut *self.staticSlots.lock().unwrap())
            .into_values()
            .collect::<Vec<_>>();
        let contexts = self
            .contexts
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        for context in contexts {
            let mut slots = context.slots.lock().unwrap();
            let keys = slots
                .keys()
                .filter(|(id, _)| *id == self.identity)
                .cloned()
                .collect::<Vec<_>>();
            retired.extend(keys.into_iter().filter_map(|key| slots.shift_remove(&key)));
        }
        for host in &retired {
            let signal = host.lock().unwrap().settlementSignal.clone();
            if let Some(signal) = signal {
                signal.error(reason);
            }
        }
        self.initTimeNanos.store(0, Ordering::Release);
        Self::removeTransientInstancesOf(self.getDependencyWrappers(), self);
        drop(retired);
    }
    fn resetStaticInstance(&self) {
        self.setInstanceByContextId(&STATIC_CONTEXT, InstancePerContext::default(), None);
    }
    fn isNewable(&self) -> bool {
        let config = self.config.read().unwrap();
        config.inject.is_none() && matches!(config.metatype, Some(Metatype::Class { .. }))
    }
    fn registerDependencyTreeParent(self: &Arc<Self>, wrapper: &Arc<Self>) {
        let mut parents = wrapper.parents.lock().unwrap();
        if !self.isDetached() {
            parents.insert(self.identity, Arc::downgrade(self));
        }
    }
    fn getDependencyWrappers(&self) -> Vec<Arc<Self>> {
        let metadata = self.metadata.read().unwrap();
        metadata
            .dependencies
            .iter()
            .filter_map(|w| w.as_ref()?.upgrade())
            .chain(metadata.properties.iter().filter_map(|(_, w)| w.upgrade()))
            .chain(metadata.enhancers.iter().filter_map(DependencyRef::upgrade))
            .collect()
    }
    fn removeTransientInstancesOf(mut stack: Vec<Arc<Self>>, inquirer: &Self) {
        let mut seen = HashSet::new();
        let runtime_id = inquirer.runtime_inquirer_id();
        let legacy_prefix = format!("{}:", inquirer.id);
        let matches = |s: &str| {
            s == inquirer.id
                || s.starts_with(&legacy_prefix)
                || s.split(':').any(|part| part == runtime_id)
        };
        while let Some(wrapper) = stack.pop() {
            if !seen.insert(wrapper.identity) {
                continue;
            }
            let removed = {
                let mut slots = wrapper.staticSlots.lock().unwrap();
                let keys = slots
                    .keys()
                    .filter(|k| k.as_deref().is_some_and(matches))
                    .cloned()
                    .collect::<Vec<_>>();
                keys.into_iter()
                    .filter_map(|k| slots.shift_remove(&k))
                    .collect::<Vec<_>>()
            };
            drop(removed);
            let contexts = wrapper
                .contexts
                .lock()
                .unwrap()
                .values()
                .filter_map(Weak::upgrade)
                .collect::<Vec<_>>();
            for context in contexts {
                let removed = {
                    let mut slots = context.slots.lock().unwrap();
                    let keys = slots
                        .keys()
                        .filter(|(i, key)| {
                            *i == wrapper.identity && key.as_deref().is_some_and(matches)
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    keys.into_iter()
                        .filter_map(|k| slots.shift_remove(&k))
                        .collect::<Vec<_>>()
                };
                drop(removed);
            }
            stack.extend(wrapper.getDependencyWrappers());
        }
    }
    fn printIntrospectedAsRequestScoped(&self) {
        if self.name != "REQUEST" && super::helpers::is_debug_mode_util::isDebugMode()
            && !self.reported_request.swap(true, Ordering::Relaxed) {
            eprintln!("{} introspected as request-scoped", self.name);
        }
    }
    fn printIntrospectedAsDurable(&self) {
        if super::helpers::is_debug_mode_util::isDebugMode()
            && !self.reported_durable.swap(true, Ordering::Relaxed) {
            eprintln!("{} introspected as durable", self.name);
        }
    }
    fn generateUuid(name: &str, host: &str) -> String {
        // The native name is always present, even when it is an empty string.
        if name.is_empty() && host.is_empty() {
            UuidFactory::random_id()
        } else {
            UuidFactory::get(&format!("{name}{host}"))
        }
    }
    pub fn host_name(&self) -> &str {
        &self.hostName
    }
}
impl Drop for InstanceWrapper {
    fn drop(&mut self) {
        // Non-static contexts own their instance slots; removing a wrapper also
        // removes any live-context slots belonging to it.
        let contexts = self
            .contexts
            .get_mut()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        for context in contexts {
            let removed = {
                let mut slots = context.slots.lock().unwrap();
                let keys = slots
                    .keys()
                    .filter(|(i, _)| *i == self.identity)
                    .cloned()
                    .collect::<Vec<_>>();
                keys.into_iter()
                    .filter_map(|k| slots.shift_remove(&k))
                    .collect::<Vec<_>>()
            };
            drop(removed);
        }
    }
}

#[cfg(test)]
mod review_slots {
    use super::*;

    #[test]
    fn wrapper_reset_and_dependency_enumeration_preserve_edge_order() {
        struct Service;
        let mut meta = InstanceWrapperMetadata::new(InjectionToken::of::<Service>(), "Service");
        meta.metatype = Some(Metatype::Class {
            type_id: std::any::TypeId::of::<Service>(),
            prototype: None,
        });
        let host = InstanceWrapper::new(meta);
        assert!(host.isNewable());
        assert!(!host.id().is_empty());
        host.set_instance(Arc::new(Service));
        assert!(host.instance().unwrap().is::<Service>());
        host.resetStaticInstance();
        assert!(host.instance().is_none());
        let make = |name: &str| {
            InstanceWrapper::new(InstanceWrapperMetadata::new(
                InjectionToken::named(name),
                name,
            ))
        };
        let ctor = make("ctor");
        let prop = make("prop");
        let enhancer = make("enhancer");
        assert!(!ctor.isNewable());
        host.addCtorMetadata(1, ctor.clone());
        host.addPropertiesMetadata("role", prop.clone());
        host.addEnhancerMetadata(enhancer.clone());
        assert!(Arc::ptr_eq(&host.getEnhancersMetadata()[0], &enhancer));
        let dependencies = host.getDependencyWrappers();
        assert_eq!(dependencies.len(), 3);
        for (actual, expected) in dependencies.iter().zip([ctor, prop, enhancer]) {
            assert!(Arc::ptr_eq(actual, &expected));
        }
    }

    #[test]
    fn hook_groups_skip_request_scope_and_sort_levels_numerically() {
        use crate::hooks::utils::{
            get_instances_grouped_by_hierarchy_level::getInstancesGroupedByHierarchyLevel,
            get_sorted_hierarchy_levels::{HierarchyOrder, getSortedHierarchyLevels},
        };
        let make = |level, name: &str, scope| {
            let mut meta = InstanceWrapperMetadata::new(InjectionToken::named(name), name);
            meta.scope = scope;
            let w = InstanceWrapper::new(meta);
            w.set_hierarchyLevel(level);
            w.set_instance(Arc::new(name.to_owned()));
            (w.token.clone(), w)
        };
        let a = [make(10, "a", Scope::DEFAULT), make(2, "b", Scope::DEFAULT)];
        let b = [make(2, "c", Scope::DEFAULT), make(3, "r", Scope::REQUEST)];
        let groups = getInstancesGroupedByHierarchyLevel(&[&a, &b]);
        assert_eq!(
            getSortedHierarchyLevels(&groups, HierarchyOrder::ASC),
            [2, 10]
        );
        assert_eq!(
            getSortedHierarchyLevels(&groups, HierarchyOrder::DESC),
            [10, 2]
        );
        assert_eq!(
            groups[&2]
                .iter()
                .map(|v| v.downcast_ref::<String>().unwrap().as_str())
                .collect::<Vec<_>>(),
            ["b", "c"]
        );
    }
}
