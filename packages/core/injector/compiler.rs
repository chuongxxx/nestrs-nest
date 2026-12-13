use super::opaque_key_factory::interfaces::module_opaque_key_factory_interface::ModuleOpaqueKeyFactory;
use crate::interfaces::module_definition_interface::{
    ForwardReference, ForwardResolution, ModuleDefinition, ModuleMetadata,
};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
type ReferenceCache = HashMap<usize, (Weak<()>, Arc<ForwardResolution>)>;
#[derive(Clone)]
pub struct ModuleFactory {
    pub metadata: Arc<ModuleMetadata>,
    pub token: String,
    pub dynamicMetadata: Option<Arc<ModuleMetadata>>,
}
pub struct ModuleCompiler {
    factory: Arc<dyn ModuleOpaqueKeyFactory>,
    forwardReferences: Mutex<ReferenceCache>,
}
impl ModuleCompiler {
    pub fn new(factory: Arc<dyn ModuleOpaqueKeyFactory>) -> Self {
        Self {
            factory,
            forwardReferences: Mutex::new(HashMap::new()),
        }
    }
    pub fn moduleOpaqueKeyFactory(&self) -> Arc<dyn ModuleOpaqueKeyFactory> {
        self.factory.clone()
    }
    pub async fn compile(&self, definition: &ModuleDefinition) -> Result<ModuleFactory, String> {
        // The resolved target, not the forward reference object, determines identity.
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
        let (metadata, dynamic) = self.extractMetadata(definition)?;
        let token = if dynamic {
            self.factory.createForDynamic(&metadata)
        } else {
            self.factory.createForStatic(&metadata)
        };
        Ok(ModuleFactory {
            token,
            dynamicMetadata: dynamic.then(|| metadata.clone()),
            metadata,
        })
    }
    /// Native equivalent of compile(Promise<DynamicModule>). Preserve the existing
    /// borrowed synchronous-definition API and await the supplied future directly.
    pub async fn compile_async(
        &self,
        definition: impl Future<Output = Result<ModuleDefinition, String>> + Send,
    ) -> Result<ModuleFactory, String> {
        let definition = definition.await?;
        self.compile(&definition).await
    }
    pub fn extractMetadata(
        &self,
        definition: &ModuleDefinition,
    ) -> Result<(Arc<ModuleMetadata>, bool), String> {
        match definition {
            ModuleDefinition::Static(m) => Ok((m.clone(), false)),
            ModuleDefinition::Dynamic(m) => Ok((m.clone(), true)),
            ModuleDefinition::Forward(r) => self.extractMetadata(&self.resolveForwardReference(r)?),
        }
    }
    fn isForwardReference(&self, definition: &ModuleDefinition) -> bool {
        matches!(definition, ModuleDefinition::Forward(_))
    }
    pub fn isDynamicModule(&self, definition: &ModuleDefinition) -> bool {
        matches!(definition, ModuleDefinition::Dynamic(_))
    }
    pub fn resolveForwardReference(
        &self,
        reference: &ForwardReference,
    ) -> Result<ModuleDefinition, String> {
        self.try_resolve_forward_reference(reference)?
            .ok_or_else(|| "forward reference is not resolved yet".to_owned())
    }
    /// Native Option-returning form of upstream resolveForwardReference.
    pub fn try_resolve_forward_reference(
        &self,
        reference: &ForwardReference,
    ) -> Result<Option<ModuleDefinition>, String> {
        let identity = reference.identity();
        let key = identity.as_ptr() as usize;
        let (cache, expired) = {
            let mut references = self.forwardReferences.lock().unwrap();
            let expired = references
                .extract_if(|_, (identity, _)| identity.strong_count() == 0)
                .collect::<Vec<_>>();
            let cache = references
                .entry(key)
                .or_insert_with(|| (identity, Arc::new(ForwardResolution::default())))
                .1
                .clone();
            (cache, expired)
        };
        // A cached dynamic module can contain application-owned values and
        // callbacks with arbitrary destructors. Never drop them under this lock.
        drop(expired);
        cache.resolve_optional(reference)
    }
}
