#[derive(Debug, Clone, Copy)]
pub enum KafkaLogLevel {
    Nothing,
    Error,
    Warn,
    Info,
    Debug,
}
pub struct KafkaLogger;
impl KafkaLogger {
    pub fn format(
        level: KafkaLogLevel,
        namespace: &str,
        label: &str,
        message: &str,
        details: &impl serde::Serialize,
    ) -> (&'static str, String) {
        let method = match level {
            KafkaLogLevel::Nothing | KafkaLogLevel::Error => "error",
            KafkaLogLevel::Warn => "warn",
            KafkaLogLevel::Info => "log",
            KafkaLogLevel::Debug => "debug",
        };
        let entry = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            serde_json::to_string(details)
        }))
        .ok()
        .and_then(Result::ok)
        .unwrap_or_else(|| "[unserializable log entry]".into());
        (method, format!("{label} [{namespace}] {message} {entry}"))
    }
}
