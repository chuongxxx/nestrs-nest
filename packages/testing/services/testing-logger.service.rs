use nest_common::{ConsoleLogger, ConsoleLoggerOptions, LogEntry, LogLevel, LoggerService};
pub struct TestingLogger(ConsoleLogger);
impl Default for TestingLogger {
    fn default() -> Self {
        Self(ConsoleLogger::new(ConsoleLoggerOptions {
            context: Some("Testing".into()),
            ..Default::default()
        }))
    }
}
impl LoggerService for TestingLogger {
    fn argumentContext(&self) -> Option<&str> {
        Some("Testing")
    }
    fn write(&self, e: LogEntry) {
        if matches!(e.level, LogLevel::Error | LogLevel::Fatal) {
            self.0.write(e)
        }
    }
    fn setLogLevels(&self, levels: Vec<LogLevel>) {
        self.0.setLogLevels(levels)
    }
    fn isLevelEnabled(&self, l: LogLevel) -> bool {
        self.0.isLevelEnabled(l)
    }
}
