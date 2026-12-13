use crate::errors::exception_handler::LogSink;
#[derive(Clone)]
pub struct ReplLogger {
    sink: LogSink,
}
impl Default for ReplLogger {
    fn default() -> Self {
        Self::new(std::sync::Arc::new(|s| eprintln!("{s}")))
    }
}
impl ReplLogger {
    pub fn new(sink: LogSink) -> Self {
        Self { sink }
    }
    pub fn log(&self, message: &str, context: Option<&str>) {
        if !matches!(
            context,
            Some("RoutesResolver" | "RouterExplorer" | "NestApplication")
        ) {
            match context.filter(|s| !s.is_empty()) {
                Some(context) => (self.sink)(&format!("[{context}] {message}")),
                None => (self.sink)(message),
            }
        }
    }
    pub fn error(&self, message: &str) {
        (self.sink)(message);
    }
}
