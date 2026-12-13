use super::exception_handler::ExceptionHandler;
use std::future::Future;
/// Command-line teardown for callers that choose the NestJS process policy.
pub fn DEFAULT_TEARDOWN<E>(_: &E) {
    std::process::exit(1);
}

/// Embedded callers can supply their own teardown and retain the Result.
#[derive(Default)]
pub struct ExceptionsZone {
    exceptionHandler: ExceptionHandler,
}
impl ExceptionsZone {
    pub fn runOrExit<T, E: std::fmt::Display>(
        &self, callback: impl FnOnce() -> Result<T, E>, flush: Option<impl FnOnce()>,
    ) -> Result<T, E> {
        self.run(callback, DEFAULT_TEARDOWN, flush)
    }
    pub async fn asyncRunOrExit<T, E: std::fmt::Display, F: Future<Output = Result<T, E>>>(
        &self, callback: impl FnOnce() -> F, flush: Option<impl FnOnce()>,
    ) -> Result<T, E> {
        self.asyncRun(callback, DEFAULT_TEARDOWN, flush).await
    }
    pub fn new(exceptionHandler: ExceptionHandler) -> Self {
        Self { exceptionHandler }
    }
    fn finish<T, E: std::fmt::Display>(
        &self,
        result: Result<T, E>,
        teardown: impl FnOnce(&E),
        flush: Option<impl FnOnce()>,
    ) -> Result<T, E> {
        if let Err(error) = &result {
            self.exceptionHandler.handle(error);
            if let Some(flush) = flush {
                flush();
            }
            teardown(error);
        }
        result
    }
    /// Convert an unwinding callback into the same error path as a rejected
    /// result. The typed run API remains available for arbitrary error types.
    pub fn runCatching<T>(
        &self,
        callback: impl FnOnce() -> Result<T, String>,
        teardown: impl FnOnce(&String),
        flush: Option<impl FnOnce()>,
    ) -> Result<T, String> {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(callback))
            .unwrap_or_else(|_| Err("application callback panicked".into()));
        self.finish(result, teardown, flush)
    }
    pub async fn asyncRunCatching<T, F: Future<Output = Result<T, String>>>(
        &self,
        callback: impl FnOnce() -> F,
        teardown: impl FnOnce(&String),
        flush: Option<impl FnOnce()>,
    ) -> Result<T, String> {
        let result = crate::helpers::rethrow::invoke_callback(callback).await.and_then(|v| v);
        self.finish(result, teardown, flush)
    }
    pub fn run<T, E: std::fmt::Display>(
        &self,
        callback: impl FnOnce() -> Result<T, E>,
        teardown: impl FnOnce(&E),
        flush: Option<impl FnOnce()>,
    ) -> Result<T, E> {
        self.finish(callback(), teardown, flush)
    }
    pub async fn asyncRun<T, E: std::fmt::Display, F: Future<Output = Result<T, E>>>(
        &self,
        callback: impl FnOnce() -> F,
        teardown: impl FnOnce(&E),
        flush: Option<impl FnOnce()>,
    ) -> Result<T, E> {
        self.finish(callback().await, teardown, flush)
    }
}
