use super::interceptors_consumer::NestInterceptor;
use crate::helpers::context_creator::ContextCreator;
use crate::injector::instance_wrapper::{ContextId, InjectionToken};
#[derive(Default)]
pub struct InterceptorsContextCreator;
impl ContextCreator<NestInterceptor> for InterceptorsContextCreator {}
impl InterceptorsContextCreator {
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
        global: &[NestInterceptor],
        class: &[NestInterceptor],
        method: &[NestInterceptor],
    ) -> Vec<NestInterceptor> {
        self.createContext(global, class, method)
    }
    pub fn getGlobalMetadata(&self, global: &[NestInterceptor]) -> Vec<NestInterceptor> {
        global.to_vec()
    }

    pub async fn getGlobalMetadataInContext(
        &self,
        config: &crate::ApplicationConfig,
        context: &ContextId,
        hasInquirer: bool,
    ) -> Result<Vec<NestInterceptor>, String> {
        crate::helpers::context_creator::resolveGlobalMetadata(
            config,
            context,
            hasInquirer,
            crate::constants::EnhancerSubtype::Interceptor,
            config.getGlobalInterceptors(),
        )
        .await
    }

    /// Bind to the declaring module and consumer without shared mutable
    /// module state. A missing binding must never silently bypass a handler.
    pub async fn getInterceptorInstance<T: crate::helpers::context_utils::InterceptorClass>(
        &self,
        module: &crate::ModuleRef,
        host: &InjectionToken,
        context: &ContextId,
    ) -> Result<std::sync::Arc<T>, String> {
        module
            .resolveEnhancer(&InjectionToken::of::<T>(), host, context)
            .await?
            .downcast::<T>()
            .map_err(|_| "interceptor type mismatch".to_owned())
    }
}
