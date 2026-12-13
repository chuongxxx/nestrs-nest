use super::pipes_consumer::PipeTransform;
use crate::helpers::context_creator::ContextCreator;
use crate::injector::instance_wrapper::{ContextId, InjectionToken};
#[derive(Default)]
pub struct PipesContextCreator;
impl ContextCreator<PipeTransform> for PipesContextCreator {}
impl PipesContextCreator {
    /// Look up the host module's injectable without constructing an instance.
    pub fn getInstanceByMetatype(
        &self,
        module: Option<&crate::injector::module::Module>,
        metatype: &crate::injector::instance_wrapper::InjectionToken,
    ) -> Option<std::sync::Arc<crate::injector::instance_wrapper::InstanceWrapper>> {
        module?.getWrapper(metatype, crate::injector::module::HostCollection::Injectables)
    }

    pub fn create(
        &self,
        global: &[PipeTransform],
        class: &[PipeTransform],
        method: &[PipeTransform],
    ) -> Vec<PipeTransform> {
        self.createContext(global, class, method)
    }
    pub fn getGlobalMetadata(&self, global: &[PipeTransform]) -> Vec<PipeTransform> {
        global.to_vec()
    }

    pub async fn getGlobalMetadataInContext(
        &self,
        config: &crate::ApplicationConfig,
        context: &ContextId,
        hasInquirer: bool,
    ) -> Result<Vec<PipeTransform>, String> {
        crate::helpers::context_creator::resolveGlobalMetadata(
            config,
            context,
            hasInquirer,
            crate::constants::EnhancerSubtype::Pipe,
            config.getGlobalPipes(),
        )
        .await
    }

    /// Bind to the declaring module and consumer without shared mutable
    /// module state. A missing binding must never silently bypass a handler.
    pub async fn getPipeInstance<T: crate::helpers::context_utils::PipeTransformClass>(
        &self,
        module: &crate::ModuleRef,
        host: &InjectionToken,
        context: &ContextId,
    ) -> Result<std::sync::Arc<T>, String> {
        module
            .resolveEnhancer(&InjectionToken::of::<T>(), host, context)
            .await?
            .downcast::<T>()
            .map_err(|_| "pipe type mismatch".to_owned())
    }
}
