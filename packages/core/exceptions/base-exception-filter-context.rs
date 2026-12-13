use crate::{
    helpers::context_utils::ExceptionFilterClass,
    injector::{
        instance_wrapper::{ContextId, InjectionToken},
        module_ref::ModuleRef,
    },
    router::interfaces::exceptions_filter_interface::{
        ExceptionFilterMetadata, ExceptionFilterSelector, SelectedExceptionFilter,
    },
};
use std::sync::Arc;
#[derive(Default)]
pub struct BaseExceptionFilterContext;
impl BaseExceptionFilterContext {
    /// Look up the host module's injectable without constructing an instance.
    pub fn getInstanceByMetatype(
        &self,
        module: Option<&crate::injector::module::Module>,
        metatype: &crate::injector::instance_wrapper::InjectionToken,
    ) -> Option<std::sync::Arc<crate::injector::instance_wrapper::InstanceWrapper>> {
        module?.getWrapper(metatype, crate::injector::module::HostCollection::Injectables)
    }

    pub fn reflectCatchExceptions<T: ExceptionFilterClass>(&self) -> ExceptionFilterSelector {
        ExceptionFilterSelector {
            statuses: T::statuses(),
            types: T::exceptionTypes(),
        }
    }

    /// A failed constructor must not run again while handling its own error.
    pub fn getFilterInstance<T: ExceptionFilterClass>(
        &self,
        module: &ModuleRef,
        host: &InjectionToken,
        context: &ContextId,
    ) -> Result<Option<SelectedExceptionFilter>, String> {
        let Some(instance) =
            module.getInitializedEnhancer(&InjectionToken::of::<T>(), host, context)?
        else {
            return Ok(None);
        };
        let instance = instance
            .downcast::<T>()
            .map_err(|_| "filter type mismatch".to_owned())?;
        Ok(Some(SelectedExceptionFilter {
            selector: self.reflectCatchExceptions::<T>(),
            func: Arc::new(move |error, req, res| instance.clone().catch(error, req, res)),
        }))
    }

    pub fn createConcreteContext(
        &self,
        metadata: &[ExceptionFilterMetadata],
    ) -> Vec<ExceptionFilterMetadata> {
        metadata.to_vec()
    }
}
