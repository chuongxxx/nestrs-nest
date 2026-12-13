use crate::injector::instance_wrapper::{
    InjectionToken, Instance, NativeConstructor, Provider, Scope,
};
use crate::injector::module::ProviderRegistration;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::thread::ThreadId;
use futures_util::future::{BoxFuture, FutureExt, Shared};
use std::future::Future;

pub type EnhancerAdapter = fn(Instance) -> Result<Instance, String>;
#[derive(Clone)]
pub struct NativeProvider {
    pub enhancer_adapter: Option<EnhancerAdapter>,
    pub registration: ProviderRegistration,
    pub constructor: Option<NativeConstructor>,
    pub lifecycle: crate::hooks::NativeLifecycle,
    pub controller: Option<NativeControllerMetadata>,
    pub inherited_http_enhancers: Vec<NativeHttpEnhancerMetadata>,
    pub own_http_enhancers: Option<NativeHttpEnhancerMetadata>,
    pub external_enhancers:
        Vec<crate::helpers::external_context_creator::NativeExternalEnhancerMetadata>,
    pub metadata: Vec<NativeMetadataEntry>,
    pub enhancer_references: Vec<NativeEnhancerReference>,
}
impl NativeProvider {
    /// Generated only for structs whose dependencies are all property setters.
    /// The factory is the whole constructor, so it must run once per host.
    #[doc(hidden)]
    pub fn withPropertyPrototype<T: Send + Sync + 'static>(mut self, allocate: fn() -> T) -> Self {
        use crate::injector::instance_wrapper::Metatype;
        if let Provider::Class { metatype: Metatype::Class { type_id, prototype }, .. } =
            &mut self.registration.provider
        {
            assert_eq!(*type_id, std::any::TypeId::of::<T>());
            *prototype = Some(Arc::new(move || Arc::new(allocate())));
            self.metadata.push(NativeMetadataEntry {
                key: "nest:property_prototype".into(),
                method: None,
                value: nest_common::MetadataValue::Bool(true),
            });
        }
        self
    }
    /// Keep a sized Arc inside Any so decorators can substitute a different
    /// implementation of the same (possibly unsized) service contract.
    pub fn contract<T: ?Sized + Send + Sync + 'static>(value: Arc<T>) -> Self {
        Self::new(ProviderRegistration::custom(
            InjectionToken::reflected::<T>(),
            std::any::type_name::<T>(),
            Provider::Value(Arc::new(value)),
        ))
    }
    /// A custom class descriptor keeps its constructor, metadata and lifecycle;
    /// only its lookup token changes. Scanner owns repeated APP_* registrations.
    pub fn with_token(mut self, token: impl Into<InjectionToken>) -> Self {
        self.registration.token = token.into();
        self.registration.custom = true;
        self
    }
    /// Descriptor overrides take precedence over the class decorator, including
    /// when the scanner chooses the collection for an APP_* registration.
    pub fn with_class_options(mut self, scope: Option<Scope>, durable: Option<bool>) -> Self {
        let registration = &mut self.registration;
        if let Provider::Class {
            scope: class_scope,
            durable: class_durable,
            ..
        } = &mut registration.provider
        {
            registration.scope = scope.unwrap_or(registration.scope);
            registration.durable = durable.or(registration.durable);
            *class_scope = registration.scope;
            *class_durable = registration.durable;
        }
        self
    }
    pub fn new(registration: ProviderRegistration) -> Self {
        Self {
            enhancer_adapter: None,
            registration,
            constructor: None,
            lifecycle: Default::default(),
            controller: None,
            inherited_http_enhancers: Vec::new(),
            own_http_enhancers: None,
            external_enhancers: Vec::new(),
            metadata: Vec::new(),
            enhancer_references: Vec::new(),
        }
    }
    pub fn with_metadata(mut self, metadata: Vec<NativeMetadataEntry>) -> Self {
        self.metadata.extend(metadata);
        self
    }
    /// Explicit descriptor inheritance for Rust composition. Parents are applied
    /// in order, followed by the child's own entries. No constructors or routes
    /// are inherited; inherited method metadata refers to child method names.
    pub fn with_metadata_from(mut self, parents: Vec<NativeProvider>) -> Self {
        let mut inherited = parents
            .iter()
            .flat_map(|p| p.external_enhancers.iter().cloned())
            .collect::<Vec<_>>();
        inherited.append(&mut self.external_enhancers);
        self.external_enhancers = inherited;
        if !self.external_enhancers.is_empty() {
            self.registration.entry = true;
        }
        let mut http = Vec::new();
        for parent in &parents {
            http.extend(parent.inherited_http_enhancers.iter().cloned());
            http.extend(parent.own_http_enhancers.iter().cloned());
        }
        http.append(&mut self.inherited_http_enhancers);
        self.inherited_http_enhancers = http;
        let mut references = parents
            .iter()
            .flat_map(|parent| {
                parent
                    .enhancer_references
                    .iter()
                    .filter(|reference| reference.parameter.is_none())
                    .cloned()
            })
            .collect::<Vec<_>>();
        references.append(&mut self.enhancer_references);
        self.enhancer_references = references;
        let mut entries = Vec::<NativeMetadataEntry>::new();
        for entry in parents
            .into_iter()
            .flat_map(|p| p.metadata)
            .chain(self.metadata)
        {
            if entry.key == crate::repl::native_functions::NATIVE_METHODS_METADATA
                && entry.method.is_none()
            {
                continue;
            }
            entries.retain(|old| old.key != entry.key || old.method != entry.method);
            entries.push(entry);
        }
        self.metadata = entries;
        self
    }
    /// Compile-time method discovery for native REPL and metadata consumers.
    pub fn with_public_methods(mut self, methods: Vec<String>) -> Self {
        use crate::services::reflector_service::MetadataValue;
        let key = crate::repl::native_functions::NATIVE_METHODS_METADATA;
        self.metadata
            .retain(|entry| entry.key != key || entry.method.is_some());
        self.metadata.push(NativeMetadataEntry {
            key: key.into(),
            method: None,
            value: MetadataValue::Array(methods.into_iter().map(MetadataValue::String).collect()),
        });
        self
    }
    pub fn with_external_enhancers(
        mut self,
        metadata: crate::helpers::external_context_creator::NativeExternalEnhancerMetadata,
    ) -> Self {
        self.external_enhancers.push(metadata);
        self.registration.entry = true;
        self
    }
    pub fn with_enhancer_references(mut self, references: Vec<NativeEnhancerReference>) -> Self {
        self.enhancer_references.extend(references);
        self
    }
    pub fn with_http_enhancers(mut self, metadata: NativeHttpEnhancerMetadata) -> Self {
        self.own_http_enhancers = Some(metadata);
        self
    }
    pub fn with_controller(mut self, metadata: NativeControllerMetadata) -> Self {
        self.controller = Some(metadata);
        self
    }
    pub fn with_lifecycle(mut self, lifecycle: crate::hooks::NativeLifecycle) -> Self {
        self.lifecycle = lifecycle;
        self
    }
    pub fn with_constructor(mut self, constructor: NativeConstructor) -> Self {
        self.constructor = Some(constructor);
        self
    }
    pub fn value(token: InjectionToken, name: &str, value: Instance) -> Self {
        Self::new(ProviderRegistration::custom(
            token,
            name,
            Provider::Value(value),
        ))
    }
    pub fn global_guard<T: crate::helpers::context_utils::CanActivate>() -> Self {
        let mut provider = T::provider().with_token(crate::APP_GUARD);
        provider.enhancer_adapter = Some(|instance| {
            let guard = instance.downcast::<T>().map_err(|_| "APP_GUARD instance mismatch")?;
            let f: nest_common::contracts::guard::Guard = Arc::new(move |ctx| guard.clone().canActivate(ctx));
            Ok(Arc::new(f))
        });
        provider
    }
    pub fn global_interceptor<T: crate::helpers::context_utils::InterceptorClass>() -> Self {
        let mut provider = T::provider().with_token(crate::APP_INTERCEPTOR);
        provider.enhancer_adapter = Some(|instance| {
            let class = instance.downcast::<T>().map_err(|_| "APP_INTERCEPTOR instance mismatch")?;
            let f: nest_common::contracts::interceptor::NestInterceptor =
                Arc::new(move |ctx, next| class.clone().intercept(ctx, next));
            Ok(Arc::new(f))
        });
        provider
    }
    pub fn global_pipe<T: crate::helpers::context_utils::PipeTransformClass>() -> Self {
        let mut provider = T::provider().with_token(crate::APP_PIPE);
        provider.enhancer_adapter = Some(|instance| {
            let class = instance.downcast::<T>().map_err(|_| "APP_PIPE instance mismatch")?;
            let f: nest_common::contracts::pipe::PipeTransform =
                Arc::new(move |value, meta| class.clone().transform(value, meta));
            Ok(Arc::new(f))
        });
        provider
    }
    pub fn global_filter<T: crate::helpers::context_utils::ExceptionFilterClass>() -> Self {
        use nest_common::contracts::exception_filter::{ExceptionFilterSelector, SelectedExceptionFilter};
        let mut provider = T::provider().with_token(crate::APP_FILTER);
        provider.enhancer_adapter = Some(|instance| {
            let class = instance.downcast::<T>().map_err(|_| "APP_FILTER instance mismatch")?;
            Ok(Arc::new(SelectedExceptionFilter {
                selector: ExceptionFilterSelector { statuses: T::statuses(), types: T::exceptionTypes() },
                func: Arc::new(move |err, req, res| class.clone().catch(err, req, res)),
            }))
        });
        provider
    }
}
/// Rust compile-time reflection contracts. Both macros and hand-written registration
/// use these same descriptors; no global mutable metadata registry is needed.
/// Declarative graph metadata, without executing a route or enhancer factory.
#[derive(Clone)]
pub struct NativeEnhancerReference {
    pub parameter: Option<usize>,
    pub token: Option<InjectionToken>,
    pub name: String,
    pub method: Option<String>,
    pub subtype: crate::constants::EnhancerSubtype,
}
pub use nest_common::contracts::metadata::NativeMetadataEntry;
pub trait NativeInjectable: Send + Sync + 'static {
    fn provider() -> NativeProvider;
}
pub trait NativeController: NativeInjectable {}
pub trait NativeModule: Send + Sync + 'static {
    fn definition() -> ModuleDefinition;
}
pub type HttpEnhancerFactory = Arc<
    dyn Fn(
            &crate::ModuleRef,
            &InjectionToken,
        ) -> crate::router::router_execution_context::NativeHttpEnhancers
        + Send
        + Sync,
>;
#[derive(Clone)]
pub struct NativeHttpEnhancerMetadata {
    pub registrations: Vec<NativeProvider>,
    pub class: HttpEnhancerFactory,
    pub methods: std::collections::BTreeMap<String, HttpEnhancerFactory>,
}
#[derive(Clone)]
pub struct NativeControllerMetadata {
    pub enhancers: Vec<NativeProvider>,
    pub paths: Vec<String>,
    pub version: Option<Vec<Option<String>>>,
    pub host: Option<String>,
    /// Additional host alternatives; an empty list uses the legacy `host`.
    pub hosts: Vec<String>,
    pub routes: fn(
        crate::injector::module_ref::ModuleRef,
    ) -> Vec<crate::router::paths_explorer::RouteDefinition>,
}
#[derive(Clone)]
pub struct ModuleMetadata {
    pub module: NativeProvider,
    pub imports: Vec<ModuleDefinition>,
    pub providers: Vec<NativeProvider>,
    pub controllers: Vec<NativeProvider>,
    pub exports: Vec<InjectionToken>,
    pub global: bool,
    pub modulePath: Vec<String>,
    /// Optional compile-time registration of NestModule::configure.
    pub asyncMiddlewareConfigurer: Option<crate::middleware::builder::AsyncMiddlewareConfigurer>,
    pub middlewareConfigurer: Option<crate::middleware::builder::MiddlewareConfigurer>,
    /// Explicit canonical data for the deep-hash strategy. A closure cannot be serialized.
    pub dynamicFingerprint: Option<String>,
    pub dynamicIdentity: u64,
}
static IDENTITY: AtomicU64 = AtomicU64::new(1);
pub type AsyncModuleOptions<T> =
    nest_common::ConfigurableModuleAsyncOptions<T, ModuleDefinition>;
impl ModuleMetadata {
    /// Use the same imports, injection and factory path as configurable modules.
    pub fn registerAsync<T: Send + Sync + 'static>(
        self,
        token: InjectionToken,
        options: AsyncModuleOptions<T>,
    ) -> ModuleDefinition {
        nest_common::ConfigurableModuleBuilder::<T>::new(
            self,
            nest_common::ConfigurableModuleBuilderOptions {
                optionsInjectionToken: Some(token),
                ..Default::default()
            },
        ).build().ConfigurableModuleClass.registerAsync(options)
    }
    pub fn withMiddleware<T: crate::middleware::builder::NestModule>(mut self) -> Self {
        self.asyncMiddlewareConfigurer = None;
        self.middlewareConfigurer = Some(|instance, consumer, module| {
            let instance = instance
                .downcast::<T>()
                .map_err(|_| "module middleware configurer type mismatch".to_owned())?;
            instance.configure(consumer, module)
        });
        self
    }
    pub fn withAsyncMiddleware<T: crate::middleware::builder::AsyncNestModule>(mut self) -> Self {
        self.middlewareConfigurer = None;
        self.asyncMiddlewareConfigurer = Some(|instance, consumer, module| {
            Box::pin(async move {
                let module_instance = instance.downcast::<T>()
                    .map_err(|_| "async middleware configurer type mismatch".to_owned())?;
                module_instance.configure(consumer, module).await
            })
        });
        self
    }
    pub fn new<T: Default + Send + Sync + 'static>(name: &str) -> Self {
        Self::fromProvider(
            NativeProvider::new(ProviderRegistration::class::<T>(name, Scope::DEFAULT, None))
                .with_constructor(NativeConstructor::sync(Vec::new(), |_| {
                    Ok(Arc::new(T::default()) as Instance)
                })),
        )
    }
    /// Module classes participate in the same DI and lifecycle pipeline as
    /// providers. This supports module constructors without requiring Default.
    pub fn fromInjectable<T: NativeInjectable>() -> Self {
        Self::fromProvider(T::provider())
    }
    pub(crate) fn fromProvider(module: NativeProvider) -> Self {
        Self {
            module,
            imports: Vec::new(),
            providers: Vec::new(),
            controllers: Vec::new(),
            exports: Vec::new(),
            global: false,
            modulePath: Vec::new(),
            middlewareConfigurer: None,
            asyncMiddlewareConfigurer: None,
            dynamicFingerprint: None,
            dynamicIdentity: IDENTITY.fetch_add(1, Ordering::Relaxed),
        }
    }
}
/// A successful forward reference is published once; failed attempts are retryable.
/// User code is never executed under the state mutex. The compiler owns its own
/// cache (matching upstream's compiler-local WeakMap); direct resolve() callers
/// retain the reference-local cache for compatibility with the native API.
#[derive(Clone)]
pub struct ForwardReference {
    pending: Option<Shared<BoxFuture<'static, Result<ModuleDefinition, String>>>>,
    resolver: Arc<dyn Fn() -> Result<Option<ModuleDefinition>, String> + Send + Sync>,
    identity: Arc<()>,
    cache: Arc<ForwardResolution>,
}
#[derive(Default)]
enum ForwardState {
    #[default]
    Empty,
    Resolving(ThreadId),
    Ready(ModuleDefinition),
}
#[derive(Default)]
pub(crate) struct ForwardResolution {
    state: Mutex<ForwardState>,
    ready: Condvar,
}
// Protect against cycles of synchronous forward resolvers waiting on other
// resolver owners, including on different OS threads. It cannot detect arbitrary
// joins or locks acquired by application callbacks.
static FORWARD_WAITS: OnceLock<Mutex<HashMap<ThreadId, ThreadId>>> = OnceLock::new();
struct ForwardWait(ThreadId);
impl ForwardWait {
    fn register(waiter: ThreadId, owner: ThreadId) -> Result<Self, String> {
        let mut waits = FORWARD_WAITS.get_or_init(Default::default).lock().unwrap();
        let mut cursor = owner;
        // A waiter has at most one edge. Check before inserting to avoid a cycle.
        loop {
            if cursor == waiter {
                return Err("circular forward reference resolution".into());
            }
            match waits.get(&cursor) {
                Some(next) => cursor = *next,
                None => break,
            }
        }
        waits.insert(waiter, owner);
        Ok(Self(waiter))
    }
}
impl Drop for ForwardWait {
    fn drop(&mut self) {
        FORWARD_WAITS
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .remove(&self.0);
    }
}
impl ForwardResolution {
    pub(crate) fn resolve_optional(
        &self,
        reference: &ForwardReference,
    ) -> Result<Option<ModuleDefinition>, String> {
        let current = std::thread::current().id();
        let mut state = self.state.lock().unwrap();
        loop {
            match &*state {
                ForwardState::Ready(result) => return Ok(Some(result.clone())),
                ForwardState::Empty => {
                    *state = ForwardState::Resolving(current);
                    break;
                }
                ForwardState::Resolving(owner) => {
                    let wait = ForwardWait::register(current, *owner)?;
                    state = self.ready.wait(state).unwrap();
                    drop(wait);
                }
            }
        }
        drop(state);
        // Reset the flight even if an application resolver unwinds. Preserve
        // the panic for the caller rather than poisoning this cache or hanging
        // other callers forever.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let result = (reference.resolver)()?;
            if matches!(result, Some(ModuleDefinition::Forward(_))) {
                return Err("forward reference must resolve to a static or dynamic module".into());
            }
            Ok(result)
        }));
        let mut state = self.state.lock().unwrap();
        *state = match &result {
            Ok(Ok(Some(definition))) => ForwardState::Ready(definition.clone()),
            _ => ForwardState::Empty,
        };
        drop(state);
        self.ready.notify_all();
        match result {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
}
impl ForwardReference {
    // Shared keeps a single import identity even when multiple branches
    // encounter the same module or an awaiting task is cancelled.
    fn pending(future: BoxFuture<'static, Result<ModuleDefinition, String>>) -> Self {
        let shared = future.shared();
        let completed = shared.clone();
        let mut reference = Self::new(move || {
            completed.peek().cloned().ok_or_else(|| "async import has not been awaited".to_owned())?
        });
        reference.pending = Some(shared);
        reference
    }
    pub(crate) async fn await_import(&self) -> Result<(), String> {
        if let Some(pending) = &self.pending {
            pending.clone().await?;
        }
        Ok(())
    }
    pub fn new(f: impl Fn() -> Result<ModuleDefinition, String> + Send + Sync + 'static) -> Self {
        Self::optional(move || f().map(Some))
    }
    /// None corresponds to an unresolved JS null/undefined. It is not cached.
    /// Resolver errors are separate from absence and are also retryable.
    pub fn optional(
        f: impl Fn() -> Result<Option<ModuleDefinition>, String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            pending: None,
            resolver: Arc::new(f),
            identity: Arc::new(()),
            cache: Arc::new(ForwardResolution::default()),
        }
    }
    pub(crate) fn identity(&self) -> Weak<()> {
        Arc::downgrade(&self.identity)
    }
    pub fn try_resolve(&self) -> Result<Option<ModuleDefinition>, String> {
        self.cache.resolve_optional(self)
    }
    pub fn resolve(&self) -> Result<ModuleDefinition, String> {
        self.try_resolve()?
            .ok_or_else(|| "forward reference is not resolved yet".to_owned())
    }
}
#[derive(Clone)]
pub enum ModuleDefinition {
    Static(Arc<ModuleMetadata>),
    Dynamic(Arc<ModuleMetadata>),
    Forward(ForwardReference),
}
impl ModuleDefinition {
    /// Poll sibling async registrations together, as promises created in an
    /// imports array are already in flight when scanning starts. Shared keeps
    /// each result (including errors) for compilation in declaration order.
    pub(crate) async fn settle_imports(imports: &[Self]) {
        let pending = imports.iter().filter_map(|definition| match definition {
            Self::Forward(reference) => reference.pending.clone(),
            _ => None,
        }).collect::<Vec<_>>();
        if pending.len() > 1 {
            drop(futures_util::future::join_all(pending).await);
        }
    }
    /// Keep errors in the module graph so bootstrap reports them through the
    /// scanner, rather than panicking while a module's metadata is constructed.
    pub fn from_import<Kind>(value: impl IntoModuleDefinition<Kind>) -> Self {
        match value.into_module_definition() {
            Ok(module) => module,
            Err(error) => Self::Forward(ForwardReference::new(move || Err(error.clone()))),
        }
    }
    pub fn static_module(metadata: ModuleMetadata) -> Self {
        Self::Static(Arc::new(metadata))
    }
    pub fn dynamic_module(mut metadata: ModuleMetadata) -> Self {
        metadata.dynamicIdentity = IDENTITY.fetch_add(1, Ordering::Relaxed);
        Self::Dynamic(Arc::new(metadata))
    }
}

/// One import list accepts native/Common definitions and fallible configuration.
/// ConfigModule's compatibility tuple carries a service already owned by its
/// provider, so retaining only the module does not create a second DI context.
pub struct AsyncImport;
/// Unit module structs can be supplied to NestFactory just like static imports.
pub struct StaticImport;
impl<M: NativeModule> IntoModuleDefinition<StaticImport> for M {
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        Ok(M::definition())
    }
}
pub trait IntoModuleDefinition<Kind = ()> {
    fn into_module_definition(self) -> Result<ModuleDefinition, String>;
}
impl<F, M> IntoModuleDefinition<AsyncImport> for F
where
    F: Future<Output = M> + Send + 'static,
    M: IntoModuleDefinition,
{
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        let future = async move { self.await.into_module_definition() };
        Ok(ModuleDefinition::Forward(ForwardReference::pending(future.boxed())))
    }
}
impl IntoModuleDefinition for &ModuleDefinition {
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        Ok(self.clone())
    }
}
impl IntoModuleDefinition for ModuleMetadata {
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        Ok(ModuleDefinition::static_module(self))
    }
}
impl IntoModuleDefinition for ModuleDefinition {
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        Ok(self)
    }
}
impl IntoModuleDefinition for nest_common::DynamicModule {
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        Ok(self.into())
    }
}
impl<M: IntoModuleDefinition, E: std::fmt::Display> IntoModuleDefinition for Result<M, E> {
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        self.map_err(|error| error.to_string())?.into_module_definition()
    }
}
impl<M: IntoModuleDefinition, T> IntoModuleDefinition for (M, Arc<T>) {
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        self.0.into_module_definition()
    }
}
