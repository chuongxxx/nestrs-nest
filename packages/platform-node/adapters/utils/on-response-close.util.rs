use nest_core::adapters::HttpRequest;
/// The request's lifetime is retained by the transport until the last streamed byte.
pub fn onResponseClose(request: &HttpRequest, listener: impl FnOnce() + Send + 'static) {
    request.cancellation().onClose(listener);
}
