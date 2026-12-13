pub use nest_common::contracts::exception_filter::*;

use crate::{adapters::AbstractHttpAdapter, exceptions::exceptions_handler::ExceptionsHandler};
use std::sync::Arc;

/// Native handlers receive filter metadata already bound to their request context.
pub trait ExceptionsFilter: Send + Sync {
    fn create(
        &self,
        adapter: Arc<dyn AbstractHttpAdapter>,
        global: &[ExceptionFilterMetadata],
        class: &[ExceptionFilterMetadata],
        method: &[ExceptionFilterMetadata],
    ) -> ExceptionsHandler;
}
