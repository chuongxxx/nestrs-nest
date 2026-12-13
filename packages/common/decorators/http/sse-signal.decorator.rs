pub use crate::RequestCancellation;

/// Resolve the cancellation handle attached to the request by the HTTP driver.
pub fn SseSignal(context: &crate::ExecutionContextHost) -> Option<RequestCancellation> {
    if context.getType() != "http" {
        return None;
    }
    context
        .getTypedArg::<crate::HttpRequest>(0)
        .map(|request| request.cancellation())
}
