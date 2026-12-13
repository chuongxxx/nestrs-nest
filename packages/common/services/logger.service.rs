use super::{ConsoleLogger, ConsoleLoggerOptions, LogLevel, utils::isLogLevelEnabled};
use serde_json::Value;
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Clone, Debug)]
pub struct LogEntry {
    pub level: LogLevel,
    pub message: Value,
    pub context: Option<String>,
    pub stack: Option<String>,
}

macro_rules! service_methods {
    ($($method:ident => $level:ident),*) => {$(
        fn $method(&self, message: Value) {
            self.write(LogEntry{level:LogLevel::$level,message,context:None,stack:None});
        }
    )*};
}
pub trait LoggerService: Send + Sync {
    service_methods!(log=>Log,error=>Error,warn=>Warn,debug=>Debug,verbose=>Verbose,fatal=>Fatal);
    fn setLogLevels(&self, _levels: Vec<LogLevel>) {}
    fn writeWithParams(&self, entry: LogEntry, params: Option<serde_json::Map<String, Value>>) {
        if let Some(params) = params {
            self.write(entry.clone());
            self.write(LogEntry {
                message: Value::Object(params),
                ..entry
            });
        } else {
            self.write(entry);
        }
    }
    fn structuredParams(&self) -> bool {
        true
    }
    fn argumentContext(&self) -> Option<&str> {
        None
    }
    fn usesLocalConsole(&self) -> bool {
        false
    }
    fn writeArgs(&self, level: LogLevel, mut args: Vec<Value>) {
        if args.is_empty() {
            return;
        }
        let instance_context = self.argumentContext();
        let original_len = args.len() + usize::from(instance_context.is_some());
        let mut stack = None;
        if level == LogLevel::Error
            && args.len() > 1
            && args
                .last()
                .and_then(Value::as_str)
                .is_some_and(ConsoleLogger::isStackFormat)
        {
            stack = args.pop().and_then(|v| v.as_str().map(str::to_owned));
        }
        let context = if let Some(context) = instance_context {
            Some(context.to_owned())
        } else if args.len() > 1 && args.last().is_some_and(Value::is_string) {
            args.pop().and_then(|v| v.as_str().map(str::to_owned))
        } else {
            None
        };
        let structured = self.structuredParams();
        let mut params = None;
        let mut messages = Vec::new();
        for (index, value) in args.into_iter().enumerate() {
            if structured
                && index > 0
                && let Value::Object(fields) = value
            {
                params
                    .get_or_insert_with(serde_json::Map::new)
                    .extend(fields);
            } else {
                messages.push(value);
            }
        }
        if level == LogLevel::Error
            && original_len > 2
            && stack.is_none()
            && messages.len() > 1
            && messages.last().is_some_and(Value::is_string)
        {
            stack = messages.pop().and_then(|v| v.as_str().map(str::to_owned));
        }
        for message in messages {
            self.writeWithParams(
                LogEntry {
                    level,
                    message,
                    context: context.clone(),
                    stack: stack.clone(),
                },
                params.clone(),
            );
        }
    }
    fn write(&self, entry: LogEntry);
    fn isLevelEnabled(&self, _level: LogLevel) -> bool {
        true
    }
}

macro_rules! logger_methods {
    ($($method:ident => $level:ident),* $(,)?) => {
        $(pub fn $method(&self, message: impl Into<serde_json::Value>) {
            LoggerService::write(self, LogEntry {
                level: LogLevel::$level, message: message.into(), context: None, stack: None,
            });
        })*
    };
}
pub(super) use logger_methods;

#[derive(Default)]
struct LoggerState {
    overrideLogger: Option<Arc<dyn LoggerService>>,
    disabled: bool,
    logLevels: Option<Vec<LogLevel>>,
    buffering: bool,
    buffer: Vec<(
        Arc<dyn LoggerService>,
        LogEntry,
        Option<serde_json::Map<String, Value>>,
    )>,
}
fn state() -> &'static Mutex<LoggerState> {
    static LOGGER: OnceLock<Mutex<LoggerState>> = OnceLock::new();
    LOGGER.get_or_init(Mutex::default)
}
struct LocalConsole {
    options: ConsoleLoggerOptions,
    logger: OnceLock<ConsoleLogger>,
}
impl LocalConsole {
    fn get(&self) -> &ConsoleLogger {
        self.logger
            .get_or_init(|| ConsoleLogger::new(self.options.clone()))
    }
}
impl LoggerService for LocalConsole {
    fn structuredParams(&self) -> bool {
        self.options.structuredParams
    }
    fn write(&self, entry: LogEntry) {
        self.writeWithParams(entry, None);
    }
    fn writeWithParams(&self, entry: LogEntry, params: Option<serde_json::Map<String, Value>>) {
        let logger = self.get();
        let levels = state().lock().unwrap().logLevels.clone();
        if let Some(levels) = levels {
            if isLogLevelEnabled(entry.level, &levels) {
                logger.emitWithParams(entry, params);
            }
        } else {
            logger.writeWithParams(entry, params);
        }
    }
    fn isLevelEnabled(&self, level: LogLevel) -> bool {
        let levels = state().lock().unwrap().logLevels.clone();
        levels.map_or_else(
            || self.get().isLevelEnabled(level),
            |levels| isLogLevelEnabled(level, &levels),
        )
    }
}
pub struct Logger {
    context: String,
    local: Arc<dyn LoggerService>,
}
impl Default for Logger {
    fn default() -> Self {
        Self::new("")
    }
}
impl Logger {
    pub fn getTimestamp() -> String {
        super::utils::formatLogTimestamp()
    }
    pub fn new(context: impl Into<String>) -> Self {
        Self::withOptions(context, ConsoleLoggerOptions::default())
    }
    pub fn withOptions(context: impl Into<String>, options: ConsoleLoggerOptions) -> Self {
        Self {
            context: context.into(),
            local: Arc::new(LocalConsole {
                options,
                logger: OnceLock::new(),
            }),
        }
    }
    logger_methods!(log => Log, warn => Warn, error => Error, debug => Debug, verbose => Verbose, fatal => Fatal);

    pub fn global() -> &'static Logger {
        static DEFAULT: OnceLock<Logger> = OnceLock::new();
        DEFAULT.get_or_init(Logger::default)
    }
    pub fn isLevelEnabled(level: LogLevel) -> bool {
        LoggerService::isLevelEnabled(Self::global(), level)
    }
    pub fn setLogLevels(levels: Vec<LogLevel>) {
        let logger = {
            let mut state = state().lock().unwrap();
            state.logLevels = Some(levels.clone());
            state.overrideLogger.clone()
        };
        if let Some(logger) = logger {
            logger.setLogLevels(levels);
        }
    }
    pub fn overrideLogger(service: Option<Arc<dyn LoggerService>>) {
        let disabled = service.is_none();
        let service = service.filter(|logger| !logger.usesLocalConsole());
        let old = {
            let mut state = state().lock().unwrap();
            state.disabled = disabled;
            std::mem::replace(&mut state.overrideLogger, service)
        };
        drop(old);
    }
    pub fn resetOverride() {
        let old = {
            let mut state = state().lock().unwrap();
            state.disabled = false;
            state.logLevels = None;
            state.overrideLogger.take()
        };
        drop(old);
    }
    pub fn attachBuffer() {
        state().lock().unwrap().buffering = true;
    }
    pub fn detachBuffer() {
        state().lock().unwrap().buffering = false;
    }
    pub fn flush() {
        let buffer = {
            let mut state = state().lock().unwrap();
            state.buffering = false;
            std::mem::take(&mut state.buffer)
        };
        for (logger, entry, params) in buffer {
            dispatch(logger, entry, params);
        }
    }
    pub fn asCoreLogSink(self: Arc<Self>) -> crate::contracts::http_error::LogSink {
        Arc::new(move |message| self.log(message))
    }
}
impl LoggerService for Logger {
    fn argumentContext(&self) -> Option<&str> {
        (!self.context.is_empty()).then_some(&self.context)
    }
    fn structuredParams(&self) -> bool {
        let target = state().lock().unwrap().overrideLogger.clone();
        target.as_ref().unwrap_or(&self.local).structuredParams()
    }
    fn usesLocalConsole(&self) -> bool {
        true
    }
    fn setLogLevels(&self, levels: Vec<LogLevel>) {
        Logger::setLogLevels(levels);
    }
    fn write(&self, entry: LogEntry) {
        self.writeWithParams(entry, None);
    }
    fn writeWithParams(&self, mut entry: LogEntry, params: Option<serde_json::Map<String, Value>>) {
        if entry.context.is_none() && !self.context.is_empty() {
            entry.context = Some(self.context.clone());
        }
        {
            let mut state = state().lock().unwrap();
            if state.buffering {
                state.buffer.push((self.local.clone(), entry, params));
                return;
            }
        }
        dispatch(self.local.clone(), entry, params);
    }
    fn isLevelEnabled(&self, level: LogLevel) -> bool {
        target(self.local.clone(), level).is_some_and(|logger| logger.isLevelEnabled(level))
    }
}

fn target(local: Arc<dyn LoggerService>, level: LogLevel) -> Option<Arc<dyn LoggerService>> {
    let state = state().lock().unwrap();
    if state.disabled
        || state
            .logLevels
            .as_ref()
            .is_some_and(|levels| !isLogLevelEnabled(level, levels))
    {
        None
    } else {
        Some(state.overrideLogger.clone().unwrap_or(local))
    }
}
fn dispatch(
    local: Arc<dyn LoggerService>,
    entry: LogEntry,
    params: Option<serde_json::Map<String, Value>>,
) {
    if let Some(logger) = target(local, entry.level) {
        logger.writeWithParams(entry, params);
    }
}
