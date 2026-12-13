use crate::{
    injector::{
        container::NestContainer,
        instance_wrapper::{InjectionToken, InstanceWrapper},
        module::Module,
    },
    interfaces::{
        module_definition_interface::{ModuleDefinition, NativeProvider},
        module_override_interface::ModuleOverride,
    },
};
use std::{collections::HashSet, sync::Arc};
#[derive(Clone)]
struct ApplicationProvider {
    adapter: Option<crate::interfaces::module_definition_interface::EnhancerAdapter>,
    kind: crate::constants::EnhancerSubtype,
    enhancerToken: String,
    moduleKey: String,
    providerKey: InjectionToken,
}
pub struct DependenciesScanner {
    container: Arc<NestContainer>,
    applicationProvidersApplyMap: std::sync::Mutex<Vec<ApplicationProvider>>,
    applicationProvidersApplyGate: std::sync::Mutex<()>,
}
impl DependenciesScanner {
    pub fn new(container: Arc<NestContainer>) -> Self {
        Self {
            container,
            applicationProvidersApplyMap: Default::default(),
            applicationProvidersApplyGate: Default::default(),
        }
    }
    pub async fn scan(
        &self,
        definition: &ModuleDefinition,
        overrides: &[ModuleOverride],
    ) -> Result<Arc<Module>, String> {
        if self.container.owns_graph_transaction()
            || crate::injector::lazy_module_loader::lazy_module_loader::is_building(&self.container)
        {
            return Err("recursive scanner invocation during graph construction".into());
        }
        // Bootstrap and LazyModuleLoader share a graph registration gate.
        // Direct external container mutation is not a scanner transaction.
        let gate = self.container.lazy_load_gate();
        let _guard = gate.lock().await;
        // Keep the composed registration future off the bootstrap stack.
        let result = self
            .container
            .atomic_configuration(Box::pin(self.scan_inner(definition, overrides)))
            .await;
        if result.is_err() && self.container.contextOptions().snapshot {
            crate::inspector::GraphInspector::new(self.container.clone()).inspectModules(None);
        }
        result
    }
    async fn scan_inner(
        &self,
        definition: &ModuleDefinition,
        overrides: &[ModuleOverride],
    ) -> Result<Arc<Module>, String> {
        let mut targets = HashSet::new();
        let compiler = self.container.getModuleCompiler();
        for item in overrides {
            let key = compiler.compile(&item.moduleToReplace).await?.token;
            if !targets.insert(key.clone()) {
                return Err("duplicate module override".into());
            }
            compiler.compile(&item.newModule).await?;
            if self.container.getModuleByKey(&key).is_some() {
                return Err(
                    "cannot override a registered module during bootstrap; use a new container"
                        .into(),
                );
            }
        }
        // Preserve pre-registered modules; roll back only exact identities introduced by this scan.
        struct BootstrapRollback<'a> {
            scanner: &'a DependenciesScanner,
            existing: Vec<Arc<Module>>,
            journals: Vec<crate::injector::module::ModuleScanTransaction>,
            pending_enhancers: usize,
            committed: bool,
        }
        impl Drop for BootstrapRollback<'_> {
            fn drop(&mut self) {
                if self.committed {
                    return;
                }
                let inserted = self
                    .scanner
                    .container
                    .getModules()
                    .values()
                    .into_iter()
                    .filter(|m| !self.existing.iter().any(|old| Arc::ptr_eq(old, m)))
                    .collect::<Vec<_>>();
                self.scanner
                    .applicationProvidersApplyMap
                    .lock()
                    .unwrap()
                    .truncate(self.pending_enhancers);
                self.journals.clear();
                self.scanner.container.removeModules(&inserted);
            }
        }
        let existing = self.container.getModules().values();
        let mut rollback = BootstrapRollback {
            scanner: self,
            journals: existing.iter().filter_map(|m| m.begin_scan()).collect(),
            existing,
            pending_enhancers: self.applicationProvidersApplyMap.lock().unwrap().len(),
            committed: false,
        };
        let result = async {
            let core = self.register_core_module_with_overrides(overrides).await?;
            let modules = self.scanForModules(definition, overrides).await?;
            let root = modules.first().cloned().ok_or("empty module scan")?;
            self.scanModulesForDependencies(&modules, overrides).await?;
            for module in &modules {
                if !module.is_bootstrap_ready() {
                    module.addCoreProviders(&self.container);
                }
            }
            if !core.is_bootstrap_ready() {
                core.addCoreProviders(&self.container);
            }
            self.calculateModulesDistance(&root);
            self.container.bindGlobalScope();
            self.resolveApplicationAliasScopes()?;
            self.addScopedEnhancersMetadata()?;
            Ok(root)
        }
        .await;
        rollback.committed = result.is_ok();
        if rollback.committed {
            for journal in rollback.journals.drain(..) {
                journal.commit();
            }
        }
        drop(rollback);
        result
    }
    pub async fn registerCoreModule(&self) -> Result<Arc<Module>, String> {
        self.container
            .atomic_configuration(self.register_core_module_with_overrides(&[]))
            .await
    }
    async fn register_core_module_with_overrides(
        &self,
        overrides: &[ModuleOverride],
    ) -> Result<Arc<Module>, String> {
        use crate::injector::internal_core_module::internal_core_module_factory::InternalCoreModuleFactory;
        if let Some(module) = self.container.getInternalCoreModuleRef() {
            return Ok(module);
        }
        let definition =
            InternalCoreModuleFactory::create_with_overrides(&self.container, overrides);
        let result = self.container.addModule(&definition).await?;
        let module = result.moduleRef;
        self.reflectProviders(&module)?;
        self.reflectExports(&module)?;
        self.container.tryRegisterCoreModuleRef(module.clone())?;
        Ok(module)
    }
    async fn getOverrideModuleByModule<'a>(
        &self,
        definition: &ModuleDefinition,
        overrides: &'a [ModuleOverride],
    ) -> Result<Option<&'a ModuleOverride>, String> {
        if overrides.is_empty() { return Ok(None); }
        let compiler = self.container.getModuleCompiler();
        let (source, dynamic) = compiler.extractMetadata(definition)?;
        for item in overrides {
            // Equal deep hashes need not denote the same registration object.
            // A forward reference resolves to the identity of its target.
            if let ModuleDefinition::Forward(reference) = &item.moduleToReplace {
                reference.await_import().await?;
            }
            let (candidate, is_dynamic) = compiler.extractMetadata(&item.moduleToReplace)?;
            if is_dynamic == dynamic && if dynamic {
                source.dynamicIdentity == candidate.dynamicIdentity
            } else {
                source.module.registration.token == candidate.module.registration.token
            } {
                return Ok(Some(item));
            }
        }
        Ok(None)
    }
    pub async fn insertModule(
        &self,
        definition: &ModuleDefinition,
    ) -> Result<crate::injector::container::AddModuleResult, String> {
        let resolved;
        let definition = if self.isForwardReference(definition) {
            let ModuleDefinition::Forward(reference) = definition else {
                unreachable!()
            };
            reference.await_import().await?;
            resolved = self.resolveForwardReference(reference)?;
            &resolved
        } else {
            definition
        };
        self.validateModuleClass(definition)?;
        self.container.register_module_only(definition).await
    }
    fn validateModuleClass(&self, definition: &ModuleDefinition) -> Result<(), String> {
        use crate::errors::messages::InvalidClassKind;
        use nest_common::constants::{INJECTABLE_WATERMARK, CONTROLLER_WATERMARK, CATCH_WATERMARK};
        let (metadata, _) = self.container.getModuleCompiler().extractMetadata(definition)?;
        let provider = &metadata.module;
        let marked = |key: &str| provider.metadata.iter().rev()
            .find(|m| m.method.is_none() && m.key == key)
            .is_some_and(|m| matches!(m.value, nest_common::MetadataValue::Bool(true)));
        let kind = if marked(INJECTABLE_WATERMARK) {
            InvalidClassKind::Provider
        } else if provider.controller.is_some() || marked(CONTROLLER_WATERMARK) {
            InvalidClassKind::Controller
        } else if marked(CATCH_WATERMARK) {
            InvalidClassKind::Filter
        } else {
            return Ok(());
        };
        Err(crate::errors::exceptions::invalid_class_module_exception::InvalidClassModuleException::new(&provider.registration.name, &[], kind).to_string())
    }
    async fn overrideModule(
        &self,
        definition: &ModuleDefinition,
        replacement: &ModuleDefinition,
    ) -> Result<crate::injector::container::AddModuleResult, String> {
        self.container.getModuleCompiler().compile(replacement).await?;
        self.validateModuleClass(replacement)?;
        self.container
            .replace_module_only(definition, replacement)
            .await
    }
    async fn insertOrOverrideModule(
        &self,
        definition: &ModuleDefinition,
        key: &str,
        overrides: &[ModuleOverride],
    ) -> Result<crate::injector::container::AddModuleResult, String> {
        if let Some(item) = self.getOverrideModuleByModule(definition, overrides).await? {
            if self.container.getModuleByKey(key).is_some() {
                return Err("cannot replace an already registered module during scan".into());
            }
            return self.overrideModule(definition, &item.newModule).await;
        }
        self.insertModule(definition).await
    }
    fn isForwardReference(&self, definition: &ModuleDefinition) -> bool {
        matches!(definition, ModuleDefinition::Forward(_))
    }
    fn resolveForwardReference(
        &self,
        reference: &crate::interfaces::module_definition_interface::ForwardReference,
    ) -> Result<ModuleDefinition, String> {
        self.container
            .getModuleCompiler()
            .resolveForwardReference(reference)
    }
    pub async fn scanForModules(
        &self,
        definition: &ModuleDefinition,
        overrides: &[ModuleOverride],
    ) -> Result<Vec<Arc<Module>>, String> {
        let nested = self.container.owns_graph_transaction();
        let result = self
            .container
            .atomic_configuration(self.scan_modules(definition, overrides, false))
            .await;
        if !nested && result.is_err() && self.container.contextOptions().snapshot {
            crate::inspector::GraphInspector::new(self.container.clone()).inspectModules(None);
        }
        result
    }
    pub(crate) async fn scan_lazy_modules(
        &self,
        definition: &ModuleDefinition,
        overrides: &[ModuleOverride],
    ) -> Result<Vec<Arc<Module>>, String> {
        self.container
            .graph_transaction(self.scan_modules(definition, overrides, true))
            .await
    }
    async fn scan_modules(
        &self,
        definition: &ModuleDefinition,
        overrides: &[ModuleOverride],
        lazy: bool,
    ) -> Result<Vec<Arc<Module>>, String> {
        // Match upstream recursive DFS registration order without growing the Rust
        // call stack. Registration order determines non-strict provider lookup.
        let mut stack = vec![definition.clone()];
        let mut visited = HashSet::new();
        let mut reflected = HashSet::new();
        let mut modules = Vec::new();
        struct ScanRollback<'a> {
            container: &'a NestContainer,
            inserted: Vec<Arc<Module>>,
            committed: bool,
        }
        impl Drop for ScanRollback<'_> {
            fn drop(&mut self) {
                if !self.committed {
                    self.container.removeModules(&self.inserted);
                }
            }
        }
        let mut rollback = ScanRollback {
            container: &self.container,
            inserted: Vec::new(),
            committed: false,
        };
        let result = async {
            while let Some(definition) = stack.pop() {
                let key = self
                    .container
                    .getModuleCompiler()
                    .compile(&definition)
                    .await?
                    .token;
                if !visited.insert(key.clone()) {
                    continue;
                }
                let result = if lazy && let Some(moduleRef) = self.container.getModuleByKey(&key) {
                    crate::injector::container::AddModuleResult {
                        moduleRef,
                        inserted: false,
                    }
                } else {
                    self.insertOrOverrideModule(&definition, &key, overrides)
                        .await?
                };
                let module = result.moduleRef;
                if result.inserted {
                    rollback.inserted.push(module.clone());
                } else if lazy && module.is_bootstrap_ready() {
                    // Upstream lazy scans skip already instantiated imports. The
                    // all-phase native marker also covers preview and failed builds.
                    continue;
                }
                if !reflected.insert(Arc::as_ptr(&module) as usize) {
                    continue;
                }
                let metadata = self
                    .container
                    .metadata(&module.token())
                    .ok_or("missing module metadata")?;
                ModuleDefinition::settle_imports(&metadata.imports).await;
                stack.extend(metadata.imports.iter().rev().cloned());
                modules.push(module);
            }
            Ok(modules)
        }
        .await;
        rollback.committed = result.is_ok();
        drop(rollback);
        // The owner of the outer transaction publishes the failure snapshot.
        result
    }
    pub fn removeModules(&self, modules: &[Arc<Module>]) {
        self.container.removeModules(modules);
    }
    pub async fn scanModulesForDependencies(
        &self,
        modules: &[Arc<Module>],
        overrides: &[ModuleOverride],
    ) -> Result<(), String> {
        self.container
            .graph_transaction(self.scan_dependencies_inner(modules, overrides))
            .await
    }
    async fn scan_dependencies_inner(
        &self,
        modules: &[Arc<Module>],
        overrides: &[ModuleOverride],
    ) -> Result<(), String> {
        // Validate every input before creating a journal or mutating a module.
        // The same opaque token can exist in another application; identity, not
        // token equality alone, determines ownership of the scanned module.
        for module in modules {
            self.requireOwnedModule(module)?;
        }
        // Registration is a two-phase operation. Retain old wrappers until
        // all exports validate; on cancellation or error restore the graph.
        struct Pending<'a> {
            scanner: &'a DependenciesScanner,
            old_len: usize,
            journals: Vec<crate::injector::module::ModuleScanTransaction>,
            committed: bool,
        }
        impl Drop for Pending<'_> {
            fn drop(&mut self) {
                if !self.committed {
                    self.scanner
                        .applicationProvidersApplyMap
                        .lock()
                        .unwrap()
                        .truncate(self.old_len);
                    self.journals.clear();
                }
            }
        }
        let mut pending = Pending {
            scanner: self,
            old_len: self.applicationProvidersApplyMap.lock().unwrap().len(),
            journals: modules
                .iter()
                .filter(|m| !m.is_bootstrap_ready())
                .filter_map(|m| m.begin_scan())
                .collect(),
            committed: false,
        };
        for module in modules.iter().filter(|module| !module.is_bootstrap_ready()) {
            self.reflectImports(module, overrides).await?;
            self.reflectProviders(module)?;
            self.reflectControllers(module)?;
        }
        for module in modules.iter().filter(|module| !module.is_bootstrap_ready()) {
            self.reflectExports(module)?;
        }
        for journal in pending.journals.drain(..) {
            journal.commit();
        }
        pending.committed = true;
        Ok(())
    }
    fn requireOwnedModule(&self, module: &Arc<Module>) -> Result<(), String> {
        if self
            .container
            .getModuleByKey(&module.token())
            .is_some_and(|current| Arc::ptr_eq(&current, module))
        {
            Ok(())
        } else {
            Err("scanner module is not registered in this container".into())
        }
    }
    pub async fn reflectImports(
        &self,
        module: &Arc<Module>,
        _overrides: &[ModuleOverride],
    ) -> Result<(), String> {
        self.requireOwnedModule(module)?;
        let metadata = self
            .container
            .metadata(&module.token())
            .ok_or("missing module metadata")?;
        for import in &metadata.imports {
            // Overrides retain the original module token, just like upstream.
            self.insertImport(import, &module.token()).await?;
        }
        Ok(())
    }
    pub fn reflectProviders(&self, module: &Arc<Module>) -> Result<(), String> {
        self.requireOwnedModule(module)?;
        let metadata = self
            .container
            .metadata(&module.token())
            .ok_or("missing module metadata")?;
        for provider in &metadata.providers {
            let token = self.insertProvider(provider.clone(), &module.token())?;
            if let Some(descriptor) = &provider.controller {
                // A controller-like provider may expose external handlers. Register
                // its enhancer dependencies with the actual host token (including APP_*).
                for enhancer in &descriptor.enhancers {
                    self.insertDeclaredEnhancer(provider, enhancer, &module.token(), &token)?;
                }
            }
            for plan in &provider.inherited_http_enhancers {
                for enhancer in &plan.registrations {
                    self.insertDeclaredEnhancer(provider, enhancer, &module.token(), &token)?;
                }
            }
            let mut registered = provider
                .controller
                .iter()
                .flat_map(|d| d.enhancers.iter())
                .chain(
                    provider
                        .inherited_http_enhancers
                        .iter()
                        .flat_map(|p| p.registrations.iter()),
                )
                .map(|e| e.registration.token.clone())
                .collect::<std::collections::HashSet<_>>();
            for plan in &provider.external_enhancers {
                for enhancer in &plan.registrations {
                    if registered.insert(enhancer.registration.token.clone()) {
                        self.insertDeclaredEnhancer(provider, enhancer, &module.token(), &token)?;
                    }
                }
            }
        }
        Ok(())
    }
    pub fn reflectControllers(&self, module: &Arc<Module>) -> Result<(), String> {
        self.requireOwnedModule(module)?;
        let metadata = self
            .container
            .metadata(&module.token())
            .ok_or("missing module metadata")?;
        for controller in &metadata.controllers {
            self.insertController(controller.clone(), &module.token())?;
            self.reflectInjectables(controller, &module.token())?;
        }
        Ok(())
    }
    pub fn reflectInjectables(
        &self,
        host: &NativeProvider,
        module_key: &str,
    ) -> Result<(), String> {
        if let Some(descriptor) = &host.controller {
            for enhancer in &descriptor.enhancers {
                self.insertDeclaredEnhancer(host, enhancer, module_key, &host.registration.token)?;
            }
        }
        for plan in &host.inherited_http_enhancers {
            for enhancer in &plan.registrations {
                self.insertDeclaredEnhancer(host, enhancer, module_key, &host.registration.token)?;
            }
        }
        let mut registered = host
            .controller
            .iter()
            .flat_map(|d| d.enhancers.iter())
            .chain(
                host.inherited_http_enhancers
                    .iter()
                    .flat_map(|p| p.registrations.iter()),
            )
            .map(|e| e.registration.token.clone())
            .collect::<std::collections::HashSet<_>>();
        for plan in &host.external_enhancers {
            for enhancer in &plan.registrations {
                if registered.insert(enhancer.registration.token.clone()) {
                    self.insertDeclaredEnhancer(
                        host,
                        enhancer,
                        module_key,
                        &host.registration.token,
                    )?;
                }
            }
        }
        Ok(())
    }
    fn insertDeclaredEnhancer(
        &self,
        host: &NativeProvider,
        enhancer: &NativeProvider,
        module_key: &str,
        host_token: &InjectionToken,
    ) -> Result<Arc<InstanceWrapper>, String> {
        let subtype = host
            .enhancer_references
            .iter()
            .find(|reference| reference.token.as_ref() == Some(&enhancer.registration.token))
            .map(|reference| reference.subtype);
        self.container.add_injectable_with_subtype(
            enhancer.clone(),
            module_key,
            Some(host_token),
            subtype,
        )
    }
    pub fn reflectExports(&self, module: &Arc<Module>) -> Result<(), String> {
        self.requireOwnedModule(module)?;
        let metadata = self
            .container
            .metadata(&module.token())
            .ok_or("missing module metadata")?;
        for export in &metadata.exports {
            self.insertExportedProviderOrModule(export, &module.token())?;
        }
        Ok(())
    }
    pub async fn insertImport(
        &self,
        definition: &ModuleDefinition,
        token: &str,
    ) -> Result<(), String> {
        self.container.addImport(definition, token).await
    }
    pub fn insertProvider(
        &self,
        provider: NativeProvider,
        token: &str,
    ) -> Result<InjectionToken, String> {
        use crate::constants::ENHANCER_TOKEN_TO_SUBTYPE_MAP;
        let mut provider = provider;
        if let InjectionToken::String(name) = &provider.registration.token
            && provider.registration.custom
            && let Some((_, kind)) = ENHANCER_TOKEN_TO_SUBTYPE_MAP
                .iter()
                .find(|(k, _)| *k == name)
        {
            let name = name.clone();
            let uuid = crate::inspector::uuid_factory::UuidFactory::get(&name);
            let key = InjectionToken::named(format!("{name} (UUID: {uuid})"));
            provider.registration.token = key.clone();
            let adapter = provider.enhancer_adapter;
            if Self::isRequestOrTransient(provider.registration.scope) {
                self.container.add_injectable_with_subtype(provider, token, None, Some(*kind))?;
            } else {
                self.container.add_provider_with_subtype(provider, token, Some(*kind))?;
            }
            // A value decorator can run application code during registration.
            // Do not hold the publication mutex while invoking it.
            self.applicationProvidersApplyMap.lock().unwrap().push(ApplicationProvider {
                adapter,
                kind: *kind,
                enhancerToken: name,
                moduleKey: token.into(),
                providerKey: key.clone(),
            });
            return Ok(key);
        }
        self.container.addProvider(provider, token)
    }
    /// Resolve scoped APP_* aliases only after every module/import/export and
    /// global import is available. The native injector performs the same
    /// visibility lookup used for actual instance resolution.
    fn resolveApplicationAliasScopes(&self) -> Result<(), String> {
        use crate::injector::{injector::Injector, instance_wrapper::Scope};
        let records = self.applicationProvidersApplyMap.lock().unwrap().clone();
        let injector = Injector::new(self.container.clone());
        for record in records {
            let wrapper = self.getInstanceWrapper(&record.moduleKey, &record.providerKey)?;
            if !wrapper.isAlias() || wrapper.scope() != Scope::DEFAULT {
                continue;
            }
            // Match the upstream class-token inference, not an arbitrary named
            // request-scoped factory (that requires an explicit scope).
            if !matches!(
                wrapper.inject().and_then(|v| v.into_iter().next()),
                Some(InjectionToken::Type(_))
            ) {
                continue;
            }
            let module = self
                .container
                .getModuleByKey(&record.moduleKey)
                .ok_or("global enhancer module missing")?;
            let (_, target) = injector.require_alias_target(&module, &wrapper)?;
            if !target.isNotMetatype() && Self::isRequestOrTransient(target.scope()) {
                wrapper.set_alias_scope(target.scope())?;
            }
        }
        Ok(())
    }
    /// Scoped APP_* enhancers participate in controller/entry-provider scope
    /// and durability classification before the instance loader prepares the graph.
    pub fn addScopedEnhancersMetadata(&self) -> Result<(), String> {
        let records = self.applicationProvidersApplyMap.lock().unwrap().clone();
        let mut enhancers = Vec::new();
        for record in records {
            let wrapper = self.getInstanceWrapper(&record.moduleKey, &record.providerKey)?;
            if Self::isRequestOrTransient(wrapper.scope()) {
                enhancers.push(wrapper);
            }
        }
        for module in self.container.getModules().values() {
            for host in module
                .controllers()
                .into_iter()
                .map(|(_, wrapper)| wrapper)
                .chain(module.entryProviders())
            {
                for enhancer in &enhancers {
                    if !host
                        .getEnhancersMetadata()
                        .iter()
                        .any(|w| Arc::ptr_eq(w, enhancer))
                    {
                        host.tryAddEnhancerMetadata(enhancer.clone())?;
                    }
                }
            }
        }
        Ok(())
    }
    fn getInstanceWrapper(
        &self,
        moduleKey: &str,
        providerKey: &InjectionToken,
    ) -> Result<Arc<InstanceWrapper>, String> {
        let module = self.container
            .getModuleByKey(moduleKey)
            .ok_or("global enhancer module missing")?;
        module.getProviderByKey(providerKey)
            .or_else(|| module.getWrapper(providerKey, crate::injector::module::HostCollection::Injectables))
            .ok_or_else(|| "global enhancer wrapper missing".into())
    }
    fn isRequestOrTransient(scope: crate::injector::instance_wrapper::Scope) -> bool {
        use crate::injector::instance_wrapper::Scope;
        matches!(scope, Scope::REQUEST | Scope::TRANSIENT)
    }
    /// Called once, after constructor/factory initialization. Validate all static
    /// global guards/pipes/interceptors before publishing any of them.
    pub fn applyApplicationProviders(&self) -> Result<(), String> {
        let _apply = self
            .applicationProvidersApplyGate
            .try_lock()
            .map_err(|_| "global enhancer publication already running or poisoned")?;
        use crate::{
            application_config::ScopedApplicationEnhancer,
            constants::EnhancerSubtype as K,
            errors::{
                exceptions::{
                    RequestScopedGlobalEnhancerException, UninstantiatedGlobalEnhancerException,
                },
                messages::GlobalEnhancerKind,
            },
            injector::module_ref::ModuleRef,
        };
        let records = self.applicationProvidersApplyMap.lock().unwrap().clone();
        let processed = records
            .iter()
            .map(|r| (r.moduleKey.clone(), r.providerKey.clone()))
            .collect::<HashSet<_>>();
        let config = self.container.applicationConfig();
        let mut static_values = Vec::new();
        let mut scoped = Vec::new();
        let mut attached = Vec::new();
        for record in records {
            let module = self
                .container
                .getModuleByKey(&record.moduleKey)
                .ok_or("global enhancer module missing")?;
            let wrapper = self.getInstanceWrapper(&record.moduleKey, &record.providerKey)?;
            attached.push(wrapper.clone());
            if Self::isRequestOrTransient(wrapper.scope()) {
                scoped.push((
                    record.kind,
                    wrapper.clone(),
                    ScopedApplicationEnhancer {
                        adapter: record.adapter,
                        kind: record.kind,
                        providerKey: record.providerKey,
                        module: ModuleRef::new(&self.container, &module),
                    },
                ));
                continue;
            }
            if !wrapper.isDependencyTreeStatic() {
                let kind = if wrapper.isAlias() {
                    GlobalEnhancerKind::UseExisting
                } else if wrapper.isFactory() {
                    GlobalEnhancerKind::UseFactory
                } else {
                    GlobalEnhancerKind::UseClass
                };
                return Err(RequestScopedGlobalEnhancerException::new(
                    &record.enhancerToken,
                    &wrapper.name,
                    kind,
                )
                .to_string());
            }
            let instance = wrapper.instance().ok_or_else(|| {
                UninstantiatedGlobalEnhancerException::new(&record.enhancerToken, &wrapper.name)
                    .to_string()
            })?;
            let instance = match record.adapter {
                Some(adapt) => adapt(instance)?,
                None => instance,
            };
            use crate::helpers::assert_enhancer::{
                EnhancerKind, assertEnhancer, warnOnInvalidFilter,
            };
            let kind = match record.kind {
                K::Guard => Some(EnhancerKind::Guard),
                K::Pipe => Some(EnhancerKind::Pipe),
                K::Interceptor => Some(EnhancerKind::Interceptor),
                K::Filter => None,
            };
            if let Some(kind) = kind {
                assertEnhancer(&instance, kind, Some(&wrapper.name)).map_err(|e| e.to_string())?;
            } else {
                warnOnInvalidFilter(&instance, Some(&wrapper.name), |s| self.container.logger().log(s));
            }
            static_values.push((record.kind, instance));
        }
        for (kind, value) in static_values {
            match kind {
                K::Guard => config.addGlobalGuard(value),
                K::Pipe => config.addGlobalPipe(value),
                K::Interceptor => config.addGlobalInterceptor(value),
                K::Filter => config.addGlobalFilter(value),
            }
        }
        let mut bindings = Vec::new();
        for (kind, wrapper, binding) in scoped {
            match kind {
                K::Guard => config.addGlobalRequestGuard(wrapper),
                K::Pipe => config.addGlobalRequestPipe(wrapper),
                K::Interceptor => config.addGlobalRequestInterceptor(wrapper),
                K::Filter => config.addGlobalRequestFilter(wrapper),
            };
            bindings.push(binding);
        }
        config.addScopedApplicationEnhancers(bindings);
        if self.container.contextOptions().snapshot {
            let inspector = crate::inspector::GraphInspector::new(self.container.clone());
            for wrapper in attached {
                inspector.insertAttachedEnhancer(&wrapper);
            }
        }
        self.applicationProvidersApplyMap
            .lock()
            .unwrap()
            .retain(|r| !processed.contains(&(r.moduleKey.clone(), r.providerKey.clone())));
        Ok(())
    }
    pub(crate) fn hasApplicationProviders(&self) -> bool {
        !self.applicationProvidersApplyMap.lock().unwrap().is_empty()
    }
    pub fn insertController(&self, controller: NativeProvider, token: &str) -> Result<(), String> {
        self.container.addController(controller, token)
    }
    pub fn insertInjectable(
        &self,
        provider: NativeProvider,
        token: &str,
        host: Option<&InjectionToken>,
    ) -> Result<Arc<InstanceWrapper>, String> {
        self.container.addInjectable(provider, token, host)
    }
    pub fn insertExportedProviderOrModule(
        &self,
        export: &InjectionToken,
        token: &str,
    ) -> Result<(), String> {
        self.container.addExportedProviderOrModule(export, token)
    }
    pub fn isCustomProvider(&self, provider: &NativeProvider) -> bool {
        provider.registration.custom
    }
    pub fn isDynamicModule(&self, definition: &ModuleDefinition) -> bool {
        self.container
            .getModuleCompiler()
            .isDynamicModule(definition)
    }
    pub fn calculateModulesDistance(&self, root: &Arc<Module>) {
        let tree = crate::injector::topology_tree::TopologyTree::new(root.clone());
        tree.walk(|module, depth| {
            if !module.isGlobal() {
                module.set_distance(depth);
            }
        });
    }
}

#[cfg(test)]
#[test]
fn scanner_forward_ref_and_scope_dispatch_follow_the_resolved_definition() {
    use crate::injector::instance_wrapper::Scope;
    use crate::interfaces::module_definition_interface::{ForwardReference, ModuleMetadata};
    let container = std::sync::Arc::new(crate::injector::container::NestContainer::default());
    let scanner = DependenciesScanner::new(container.clone());
    let reference = ForwardReference::new(|| {
        Ok(ModuleDefinition::dynamic_module(ModuleMetadata::new::<()>(
            "Target",
        )))
    });
    let definition = ModuleDefinition::Forward(reference);
    assert!(scanner.isForwardReference(&definition));
    let ModuleDefinition::Forward(reference) = definition else {
        unreachable!()
    };
    let resolved = scanner.resolveForwardReference(&reference).unwrap();
    assert!(scanner.isDynamicModule(&resolved));
    assert!(!scanner.isForwardReference(&resolved));
    assert!(!DependenciesScanner::isRequestOrTransient(Scope::DEFAULT));
    assert!(DependenciesScanner::isRequestOrTransient(Scope::REQUEST));
    assert!(DependenciesScanner::isRequestOrTransient(Scope::TRANSIENT));
    let core =
        crate::unit_tests::support::executor::block_on(scanner.registerCoreModule()).unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &core,
        &container.getInternalCoreModuleRef().unwrap()
    ));
}
