use crate::{
    injector::{
        container::NestContainer,
        instance_wrapper::{InjectionToken, Instance, NativeConstructor, Provider},
    },
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
    router::{
        interfaces::routes_interface::{NestedRoutes, Routes},
        utils::{flattenNestedRoutePaths, flattenRoutePaths},
    },
};
use std::{collections::HashMap, sync::Arc};

/// Typed token for the native equivalent of upstream's ROUTES symbol.
pub struct RoutesToken;
pub fn ROUTES() -> InjectionToken {
    InjectionToken::of::<RoutesToken>()
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MountConflictPolicy {
    /// Opt in to an error when a module has conflicting mounts.
    Reject,
    /// NestJS defines metadata in registration order: the last mount wins.
    #[default]
    LastWins,
}
#[derive(Clone, Default)]
pub struct RouterModule {
    paths: HashMap<InjectionToken, String>,
    policy: MountConflictPolicy,
}
impl RouterModule {
    pub fn new(routes: &Routes) -> Result<Self, String> {
        Self::new_with_policy(routes, MountConflictPolicy::default())
    }
    pub fn new_with_policy(routes: &Routes, policy: MountConflictPolicy) -> Result<Self, String> {
        let mut module = Self {
            policy,
            ..Self::default()
        };
        module.initialize(routes)?;
        Ok(module)
    }
    /// Later mounts of the same module replace earlier metadata, as in NestJS.
    pub fn register(routes: &Routes) -> Result<ModuleDefinition, String> {
        Self::register_with_policy(routes, MountConflictPolicy::LastWins)
    }
    pub fn register_with_policy(
        routes: &Routes,
        policy: MountConflictPolicy,
    ) -> Result<ModuleDefinition, String> {
        let mounts = Self::new_with_policy(routes, policy)?;
        Ok(Self::register_mounts(
            mounts,
            Arc::new(Self::deepCloneRoutes(routes)),
        ))
    }
    /// Same dynamic-module integration, retaining bare module children.
    pub fn new_nested(routes: &NestedRoutes) -> Result<Self, String> {
        Self::new_nested_with_policy(routes, MountConflictPolicy::default())
    }
    pub fn new_nested_with_policy(
        routes: &NestedRoutes,
        policy: MountConflictPolicy,
    ) -> Result<Self, String> {
        let mut module = Self {
            policy,
            ..Self::default()
        };
        module.initialize_nested(routes)?;
        Ok(module)
    }
    pub fn register_nested(routes: &NestedRoutes) -> Result<ModuleDefinition, String> {
        Self::register_nested_with_policy(routes, MountConflictPolicy::LastWins)
    }
    pub fn register_nested_with_policy(
        routes: &NestedRoutes,
        policy: MountConflictPolicy,
    ) -> Result<ModuleDefinition, String> {
        Ok(Self::register_mounts(
            Self::new_nested_with_policy(routes, policy)?,
            Arc::new(routes.clone()),
        ))
    }
    fn register_mounts(mounts: Self, routes: Instance) -> ModuleDefinition {
        let mut metadata = ModuleMetadata::new::<Self>("RouterModule");
        let policy = mounts.policy;
        metadata.module = metadata
            .module
            .with_constructor(NativeConstructor::sync(Vec::new(), move |_| {
                Ok(Arc::new(mounts.clone()) as Instance)
            }));
        metadata
            .providers
            .push(NativeProvider::value(ROUTES(), "ROUTES", routes));
        if policy != MountConflictPolicy::default() {
            metadata.providers.push(NativeProvider::value(
                InjectionToken::of::<MountConflictPolicy>(),
                "RouterMountConflictPolicy",
                Arc::new(policy),
            ));
        }
        ModuleDefinition::dynamic_module(metadata)
    }
    fn deepCloneRoutes(routes: &Routes) -> Routes {
        routes.clone()
    }
    fn initialize(&mut self, routes: &Routes) -> Result<(), String> {
        for (token, path) in flattenRoutePaths(routes) {
            self.registerModulePathMetadata(token, path)?;
        }
        Ok(())
    }
    fn initialize_nested(&mut self, routes: &NestedRoutes) -> Result<(), String> {
        for (token, path) in flattenNestedRoutePaths(routes) {
            self.registerModulePathMetadata(token, path)?;
        }
        Ok(())
    }
    fn registerModulePathMetadata(
        &mut self,
        token: InjectionToken,
        path: String,
    ) -> Result<(), String> {
        let path = nest_common::internal::normalizePath(&path);
        if self.policy == MountConflictPolicy::LastWins {
            self.paths.insert(token, path);
            return Ok(());
        }
        if let Some(previous) = self.paths.get(&token) {
            if previous != &path {
                return Err(format!("module {token:?} registered at multiple paths"));
            }
        } else {
            self.paths.insert(token, path);
        }
        Ok(())
    }
    /// Read the registered module definitions from this application only.
    /// This replaces upstream's global WeakMap; no cross-container cache is needed.
    pub(crate) fn from_container(container: &NestContainer) -> Result<Self, String> {
        let mut mounts = Self::default();
        let router_type = InjectionToken::of::<Self>();
        for (token, module) in container.getModules().entries() {
            if module.metatype() != &router_type {
                continue;
            }
            let Some(metadata) = container.metadata(&token) else {
                continue;
            };
            mounts.policy = metadata
                .providers
                .iter()
                .find(|p| p.registration.token == InjectionToken::of::<MountConflictPolicy>())
                .and_then(|p| match &p.registration.provider {
                    Provider::Value(value) => value.downcast_ref::<MountConflictPolicy>().copied(),
                    _ => None,
                })
                .unwrap_or_default();
            for provider in &metadata.providers {
                if provider.registration.token != ROUTES() {
                    continue;
                }
                let Provider::Value(value) = &provider.registration.provider else {
                    return Err("RouterModule ROUTES must be a value provider".into());
                };
                if let Some(routes) = value.downcast_ref::<Routes>() {
                    mounts.initialize(routes)?;
                } else if let Some(routes) = value.downcast_ref::<NestedRoutes>() {
                    mounts.initialize_nested(routes)?;
                } else {
                    return Err("invalid RouterModule ROUTES value".into());
                }
            }
        }
        Ok(mounts)
    }
    pub fn getModulePath(&self, module: &InjectionToken) -> Option<&str> {
        self.paths.get(module).map(String::as_str)
    }
}
