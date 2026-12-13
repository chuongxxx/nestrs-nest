use crate::{
    adapters::AbstractHttpAdapter,
    exceptions::exceptions_handler::ExceptionsHandler,
    router::interfaces::exceptions_filter_interface::{
        ExceptionFilterMetadata, SelectedExceptionFilter,
    },
};
use std::sync::Arc;
pub struct RouterExceptionFilters;
impl super::interfaces::exceptions_filter_interface::ExceptionsFilter for RouterExceptionFilters {
    fn create(
        &self,
        adapter: Arc<dyn AbstractHttpAdapter>,
        global: &[ExceptionFilterMetadata],
        class: &[ExceptionFilterMetadata],
        method: &[ExceptionFilterMetadata],
    ) -> ExceptionsHandler {
        RouterExceptionFilters::create(self, adapter, global, class, method)
    }
}
impl RouterExceptionFilters {
    pub fn create(
        &self,
        adapter: Arc<dyn AbstractHttpAdapter>,
        global: &[ExceptionFilterMetadata],
        class: &[ExceptionFilterMetadata],
        method: &[ExceptionFilterMetadata],
    ) -> ExceptionsHandler {
        let filters = global
            .iter()
            .chain(class)
            .chain(method)
            .cloned()
            .map(Into::into)
            .collect::<Vec<SelectedExceptionFilter>>();
        self.createSelected(adapter, &filters, None)
    }
    /// Input order is global -> class -> method. Filter precedence is reversed.
    pub fn createSelected(
        &self,
        adapter: Arc<dyn AbstractHttpAdapter>,
        filters: &[SelectedExceptionFilter],
        logger: Option<crate::errors::exception_handler::LogSink>,
    ) -> ExceptionsHandler {
        let mut handler = ExceptionsHandler::new(adapter);
        if let Some(logger) = logger {
            handler = handler.withLogger(logger);
        }
        handler.setSelectedFilters(filters.iter().rev().cloned().collect());
        handler
    }
    pub fn getGlobalMetadata(
        &self,
        global: &[ExceptionFilterMetadata],
    ) -> Vec<ExceptionFilterMetadata> {
        global.to_vec()
    }
}

pub struct ApplicationExceptionFilters<'a> {
    config: &'a crate::ApplicationConfig,
    exceptionLogger: Option<&'a crate::errors::exception_handler::LogSink>,
}
impl RouterExceptionFilters {
    pub fn new<'a>(
        config: &'a crate::ApplicationConfig,
        logger: Option<&'a crate::errors::exception_handler::LogSink>,
    ) -> ApplicationExceptionFilters<'a> {
        ApplicationExceptionFilters {
            config,
            exceptionLogger: logger,
        }
    }
}
impl ApplicationExceptionFilters<'_> {
    pub fn warnAboutScopedGlobalFilters(&self) {
        if !self.config.takeScopedFilterWarning() {
            return;
        }
        let warning = "[RouterExceptionFilters] Global exception filters (APP_FILTER) with request or transient scope are not applied to exceptions thrown outside of controllers, e.g. in middleware, for unknown routes or while parsing the request body. Register a global filter without a scope as well to handle them.";
        if let Some(logger) = self.exceptionLogger {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| logger(warning)));
        } else {
            nest_common::Logger::new("RouterExceptionFilters").warn(warning);
        }
    }
    pub fn getGlobalMetadata(
        &self,
        context: Option<&crate::ContextId>,
    ) -> Vec<SelectedExceptionFilter> {
        use crate::exceptions::base_exception_filter::HttpError;
        let mut raw_global = self.config.getGlobalFilters();
        if let Some(context) = context {
            for binding in self
                .config
                .getScopedApplicationEnhancers(crate::constants::EnhancerSubtype::Filter)
            {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    binding.getInitialized(context)
                })) {
                    Ok(Ok(Some(filter))) => raw_global.push(filter),
                    Ok(Ok(None)) => {}
                    Ok(Err(failure)) => {
                        HttpError::Unknown(failure).logUnhandled(self.exceptionLogger)
                    }
                    Err(_) => HttpError::Unknown("scoped filter lookup panicked".into())
                        .logUnhandled(self.exceptionLogger),
                }
            }
        } else {
            self.warnAboutScopedGlobalFilters();
        }
        let mut global = Vec::new();
        for value in raw_global {
            if let Some(filter) = value.downcast_ref::<SelectedExceptionFilter>() {
                global.push(filter.clone());
            } else if let Some(filter) = value.downcast_ref::<ExceptionFilterMetadata>() {
                global.push(filter.clone().into());
            } else if !value
                .is::<crate::exceptions::external_exceptions_handler::ExternalFilterMetadata>()
                && !value
                    .is::<crate::exceptions::external_exceptions_handler::SelectedExternalFilter>()
            {
                eprintln!(
                    "{}",
                    crate::errors::messages::INVALID_FILTER_MESSAGE("APP_FILTER")
                );
            }
        }

        global
    }
}
