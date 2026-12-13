use super::{
    LOG_LEVELS, LogEntry, LogLevel, LoggerService,
    logger_service::logger_methods,
    utils::{
        RedactOptions, createRedactor, formatLogTimestamp, getEnvLogLevels, isLogLevelEnabled,
        redact::Redactor,
    },
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

pub type LogComparator = Arc<dyn Fn(&str, &str) -> std::cmp::Ordering + Send + Sync>;
pub type LogWriter = Arc<dyn Fn(LogLevel, &str) + Send + Sync>;

/// Preserve native errors until formatting without changing buffered LogEntry.
pub enum ConsoleMessage<'a> {
    Value(Value),
    Lazy(Box<dyn FnOnce() -> ConsoleMessage<'a> + 'a>),
    Class(&'static str),
    /// Preserve duplicate header/form/query keys until after redaction.
    Entries(Vec<(String, Value)>),
    Bytes(&'a [u8]),
    Error(&'a (dyn std::error::Error + 'static)),
    BigInt(i128),
    UnsignedBigInt(u128),
    Symbol(Option<&'a str>),
    Map(serde_json::Map<String, Value>),
    Set(Vec<Value>),
}

#[derive(Clone)]
pub struct ConsoleLoggerOptions {
    pub context: Option<String>,
    pub prefix: String,
    pub logLevels: Option<Vec<LogLevel>>,
    pub timestamp: bool,
    pub json: bool,
    pub colors: Option<bool>,
    pub compact: bool,
    /// Numeric compact option. Pack this many innermost levels onto a line.
    pub compactDepth: Option<usize>,
    pub sortComparator: Option<LogComparator>,
    pub showHidden: bool,
    pub forceConsole: bool,
    pub structuredParams: bool,
    pub flattenParams: bool,
    pub depth: Option<usize>,
    pub sorted: bool,
    pub maxArrayLength: Option<usize>,
    pub maxStringLength: Option<usize>,
    pub breakLength: Option<usize>,
    pub redact: Option<RedactOptions>,
    pub writer: Option<LogWriter>,
}
impl Default for ConsoleLoggerOptions {
    fn default() -> Self {
        Self {
            context: None,
            prefix: "Nest".into(),
            logLevels: None,
            timestamp: false,
            json: false,
            colors: None,
            compact: true,
            compactDepth: None,
            sortComparator: None,
            showHidden: false,
            forceConsole: false,
            structuredParams: true,
            flattenParams: false,
            depth: Some(5),
            sorted: false,
            maxArrayLength: None,
            maxStringLength: None,
            breakLength: None,
            redact: None,
            writer: None,
        }
    }
}
pub struct ConsoleLogger {
    options: ConsoleLoggerOptions,
    context: Option<String>,
    levels: std::sync::RwLock<Vec<LogLevel>>,
    redactor: Option<Redactor>,
}
impl Default for ConsoleLogger {
    fn default() -> Self {
        Self::new(ConsoleLoggerOptions::default())
    }
}
impl ConsoleLogger {
    pub fn new(options: ConsoleLoggerOptions) -> Self {
        let (levels, warning) = match options.logLevels.clone() {
            Some(levels) => (levels, None),
            None => Self::getDefaultLogLevels(),
        };
        let logger = Self {
            context: options.context.clone(),
            redactor: options.redact.clone().map(createRedactor),
            options,
            levels: std::sync::RwLock::new(levels),
        };
        if let Some(warning) = warning {
            logger.write(LogEntry {
                level: LogLevel::Warn,
                message: Value::String(warning),
                context: Some("ConsoleLogger".into()),
                stack: None,
            });
        }
        logger
    }
    fn getDefaultLogLevels() -> (Vec<LogLevel>, Option<String>) {
        static REPORTED: Mutex<Option<String>> = Mutex::new(None);
        match getEnvLogLevels() {
            Some(Ok(levels)) => (levels, None),
            None => (LOG_LEVELS.to_vec(), None),
            Some(Err(_)) => {
                let raw = std::env::var("NEST_LOG_LEVEL").unwrap_or_default();
                let mut reported = REPORTED.lock().unwrap();
                let warning = if reported.as_ref() != Some(&raw) {
                    *reported = Some(raw.clone());
                    Some(format!(
                        r#"Invalid NEST_LOG_LEVEL value "{raw}". Expected a log level ("warn"), a comma-separated list ("warn,error") or a threshold (">=warn"). Every log level is enabled instead."#
                    ))
                } else {
                    None
                };
                (LOG_LEVELS.to_vec(), warning)
            }
        }
    }
    logger_methods!(log => Log, warn => Warn, error => Error, debug => Debug, verbose => Verbose, fatal => Fatal);

    pub fn getTimestamp(&self) -> String {
        formatLogTimestamp()
    }
    pub fn setLogLevels(&self, levels: Vec<LogLevel>) {
        *self.levels.write().unwrap() = levels;
    }
    pub fn setContext(&mut self, context: impl Into<String>) {
        self.context = Some(context.into());
    }
    pub fn resetContext(&mut self) {
        self.context = self.options.context.clone();
    }
    pub fn isLevelEnabled(&self, level: LogLevel) -> bool {
        isLogLevelEnabled(level, &self.levels.read().unwrap())
    }

    pub fn isStackFormat(stack: &str) -> bool {
        static FRAME: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
        FRAME
            .get_or_init(|| {
                regex::Regex::new(r"\n[ \t]+at [^\r\n\u2028\u2029]+:[0-9]+:[0-9]+")
                    .expect("static stack frame pattern")
            })
            .is_match(stack)
    }

    fn serializeError(error: &(dyn std::error::Error + 'static)) -> Value {
        let mut seen: Vec<&(dyn std::error::Error + 'static)> = Vec::new();
        let mut current = error;
        let mut result = Value::Null;
        let mut node = &mut result;
        loop {
            if seen.iter().any(|previous| std::ptr::eq(*previous, current)) {
                *node = json!("[Circular]");
                break;
            }
            if seen.len() > 5 {
                *node = json!("[Truncated]");
                break;
            }
            seen.push(current);
            *node = json!({"name": "Error", "message": current.to_string()});
            let Some(source) = current.source() else {
                break;
            };
            current = source;
            node = &mut node["cause"];
        }
        result
    }

    fn extractJsonError(messages: &mut Vec<ConsoleMessage<'_>>) -> Option<Value> {
        let index = messages
            .iter()
            .position(|m| matches!(m, ConsoleMessage::Error(_)))?;
        let ConsoleMessage::Error(err) = messages.remove(index) else {
            unreachable!()
        };
        let error = Self::serializeError(err);
        if index == 0 {
            messages.insert(0, ConsoleMessage::Value(error["message"].clone()));
        }
        Some(error)
    }

    pub fn writeMessages(
        &self,
        level: LogLevel,
        mut messages: Vec<ConsoleMessage<'_>>,
        context: Option<String>,
        params: Option<serde_json::Map<String, Value>>,
    ) {
        if !self.isLevelEnabled(level) {
            return;
        }
        for message in &mut messages {
            while matches!(message, ConsoleMessage::Lazy(_)) {
                if let ConsoleMessage::Lazy(resolve) =
                    std::mem::replace(message, ConsoleMessage::Value(Value::Null))
                {
                    *message = resolve();
                }
            }
        }
        let mut stack = None;
        if level == LogLevel::Error && messages.len() > 1 {
            if let Some(ConsoleMessage::Value(Value::String(last))) = messages.last() {
                if Self::isStackFormat(last) {
                    stack = Some(last.clone());
                    messages.pop();
                }
            }
        }
        let mut error = if self.options.json {
            Self::extractJsonError(&mut messages)
        } else {
            None
        };
        let mut params = params.map(Value::Object);
        if let Some(redact) = &self.redactor {
            if let Some(value) = &mut params {
                redact(value);
            }
            if let Some(value) = &mut error {
                redact(value);
            }
        }
        for message in messages {
            let message = self.stringifyReplacer(message);
            let entry = LogEntry {
                level,
                message,
                context: context.clone(),
                stack: stack.clone(),
            };
            self.emit(level, self.format(entry, params.as_ref(), error.take()));
        }
    }

    fn stringifyReplacer(&self, message: ConsoleMessage<'_>) -> Value {
        // Retain numeric precision and redact collection entries before
        // turning them into inspection strings for the JSON log record.
        let mut collection = match message {
            ConsoleMessage::Value(value) => return value,
            ConsoleMessage::Class(name) => return Value::String(name.into()),
            ConsoleMessage::Lazy(resolve) => return self.stringifyReplacer(resolve()),
            ConsoleMessage::Bytes(bytes) => {
                return Value::Array(bytes.iter().copied().map(Value::from).collect());
            }
            ConsoleMessage::Entries(entries) => {
                let mut records = Value::Array(
                    entries
                        .into_iter()
                        .map(|(k, v)| Value::Object([(k, v)].into_iter().collect()))
                        .collect(),
                );
                if let Some(redact) = &self.redactor {
                    redact(&mut records);
                }
                return records;
            }
            ConsoleMessage::Error(err) => return Value::String(err.to_string()),
            ConsoleMessage::BigInt(n) => return Value::String(n.to_string()),
            ConsoleMessage::UnsignedBigInt(n) => return Value::String(n.to_string()),
            ConsoleMessage::Symbol(name) => {
                return Value::String(format!("Symbol({})", name.unwrap_or("")));
            }
            ConsoleMessage::Map(fields) => Value::Object(fields),
            ConsoleMessage::Set(items) => Value::Array(items),
        };
        if let Some(redact) = &self.redactor {
            redact(&mut collection);
        }
        match collection {
            Value::Object(fields) => {
                let entries = fields
                    .iter()
                    .map(|(key, value)| format!("{key:?} => {value}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                Value::String(format!("Map({}) {{ {entries} }}", fields.len()))
            }
            Value::Array(items) => {
                let entries = items
                    .iter()
                    .map(Value::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                Value::String(format!("Set({}) {{ {entries} }}", items.len()))
            }
            value => value,
        }
    }

    pub fn getInspectOptions(&self) -> &ConsoleLoggerOptions {
        &self.options
    }

    fn inspect(&self, value: &Value, indent: usize) -> (String, usize) {
        let options = self.getInspectOptions();
        if indent >= 256 && (value.is_array() || value.is_object()) {
            return (
                if value.is_array() {
                    "[Array]"
                } else {
                    "[Object]"
                }
                .into(),
                0,
            );
        }
        let mut height = 0usize;
        let mut parts = Vec::new();
        let mut child = |item: &Value| {
            let (text, depth) = self.inspect(item, indent + 2);
            height = height.max(depth + 1);
            text
        };
        let (start, end) = match value {
            Value::Array(items) => {
                let limit = options
                    .maxArrayLength
                    .unwrap_or(items.len())
                    .min(items.len());
                parts.extend(items[..limit].iter().map(&mut child));
                if limit < items.len() {
                    parts.push(format!("... {} more items", items.len() - limit));
                }
                if options.showHidden {
                    parts.push(format!("[length]: {}", items.len()));
                }
                ('[', ']')
            }
            Value::Object(fields) => {
                let mut keys = fields.keys().collect::<Vec<_>>();
                if let Some(compare) = &options.sortComparator {
                    keys.sort_by(|a, b| compare(a, b));
                } else if options.sorted {
                    keys.sort();
                }
                for key in keys {
                    parts.push(format!(
                        "{}: {}",
                        Value::String(key.clone()),
                        child(&fields[key])
                    ));
                }
                ('{', '}')
            }
            _ => return (value.to_string(), 0),
        };
        let inline = options
            .compactDepth
            .map_or(options.compact, |depth| height <= depth);
        let width = parts
            .iter()
            .map(|s| s.encode_utf16().count() + 2)
            .sum::<usize>()
            + indent
            + 2;
        let text = if parts.is_empty() {
            format!("{start}{end}")
        } else if inline
            && width <= options.breakLength.unwrap_or(usize::MAX)
            && parts.iter().all(|s| !s.contains('\n'))
        {
            format!("{start} {} {end}", parts.join(", "))
        } else {
            let pad = " ".repeat(indent);
            let inner = parts.join(&format!(",\n{pad}  "));
            format!("{start}\n{pad}  {inner}\n{pad}{end}")
        };
        (text, height)
    }

    fn stringifyMessage(&self, mut value: Value) -> String {
        if let Value::String(text) = value {
            return text;
        }
        let prefix = match &value {
            Value::Object(fields) => format!("Object({}) ", fields.len()),
            Value::Array(items) => format!("Array({}) ", items.len()),
            _ => String::new(),
        };
        let inspect = self.options.compactDepth.is_some()
            || self.options.sortComparator.is_some()
            || self.options.showHidden;
        let mut pending = vec![(&mut value, 0usize)];
        while let Some((node, depth)) = pending.pop() {
            match node {
                Value::Object(_) | Value::Array(_)
                    if self.options.depth.is_some_and(|max| depth > max) =>
                {
                    *node = Value::String(
                        if node.is_array() {
                            "[Array]"
                        } else {
                            "[Object]"
                        }
                        .into(),
                    );
                }
                Value::Object(fields) => {
                    if self.options.sorted {
                        fields.sort_keys();
                    }
                    pending.extend(fields.values_mut().map(|v| (v, depth + 1)));
                }
                Value::Array(items) => {
                    if !inspect
                        && let Some(limit) = self.options.maxArrayLength
                        && items.len() > limit
                    {
                        let omitted = items.len() - limit;
                        items.truncate(limit);
                        items.push(Value::String(format!("... {omitted} more items")));
                    }
                    pending.extend(items.iter_mut().map(|v| (v, depth + 1)));
                }
                Value::String(text) => {
                    if let Some(limit) = self.options.maxStringLength
                        && let Some((offset, _)) = text.char_indices().nth(limit)
                    {
                        text.truncate(offset);
                        text.push_str("...");
                    }
                }
                _ => {}
            }
        }
        if inspect {
            return format!("{prefix}{}", self.inspect(&value, 0).0);
        }
        let compact = value.to_string();
        if self.options.compact
            && self
                .options
                .breakLength
                .is_none_or(|max| compact.encode_utf16().count() <= max)
        {
            format!("{prefix}{compact}")
        } else {
            format!(
                "{prefix}{}",
                serde_json::to_string_pretty(&value).unwrap_or(compact)
            )
        }
    }
    fn stringifyParams(params: &Value) -> String {
        params.to_string()
    }

    // Like JSON.stringify's replacer, charge each separator, object key and
    // value before descending. JS string lengths count UTF-16 code units.
    fn stringifyJsonLogObject(mut record: Value) -> String {
        fn limit(value: &mut Value, length: &mut usize) {
            *length += 1 + match &*value {
                Value::String(s) => s.encode_utf16().count(),
                Value::Number(n) => n.to_string().len(),
                _ => 1,
            };
            if *length > 1_000_000 {
                if value.is_string() || value.is_array() || value.is_object() {
                    *value = Value::from("[Truncated]");
                }
                return;
            }
            match value {
                Value::Array(items) => {
                    for item in items {
                        limit(item, length);
                    }
                }
                Value::Object(fields) => {
                    for (key, item) in fields.iter_mut() {
                        *length += key.encode_utf16().count();
                        limit(item, length);
                    }
                }
                _ => {}
            }
        }
        limit(&mut record, &mut 0);
        record.to_string()
    }

    fn format(&self, mut entry: LogEntry, params: Option<&Value>, error: Option<Value>) -> String {
        if let Some(redact) = &self.redactor {
            redact(&mut entry.message);
        }
        let context = entry.context.as_deref().or(self.context.as_deref());
        if self.options.json {
            let mut value = json!({
                "level": entry.level.as_str(),
                "pid": std::process::id(),
                "timestamp": chrono::Utc::now().timestamp_millis(),
                "message": entry.message,
            });
            if let Some(context) = context.filter(|s| !s.is_empty()) {
                value["context"] = Value::from(context);
            }
            if let Some(stack) = entry.stack.filter(|s| !s.is_empty()) {
                value["stack"] = Value::from(stack);
            }
            if let Some(params) = params {
                if self.options.flattenParams
                    && let Some(fields) = params.as_object()
                {
                    let target = value.as_object_mut().unwrap();
                    for (name, field) in fields {
                        target.entry(name.clone()).or_insert_with(|| field.clone());
                    }
                } else {
                    value["params"] = params.clone();
                }
            }
            if let Some(error) = error {
                value["error"] = error;
            }
            return if self.options.compactDepth.is_some() {
                self.inspect(&value, 0).0
            } else if self.options.compact && !self.options.colors.unwrap_or(false) {
                Self::stringifyJsonLogObject(value)
            } else if self.options.compact {
                value.to_string()
            } else {
                serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string())
            };
        }
        let message = self.stringifyMessage(entry.message);
        let colors = self.options.colors.unwrap_or(true);
        let colorize = |text: String| {
            if !colors {
                return text;
            }
            let code = match entry.level {
                LogLevel::Verbose => 96,
                LogLevel::Debug => 95,
                LogLevel::Log => 32,
                LogLevel::Warn => 33,
                LogLevel::Error => 31,
                LogLevel::Fatal => 1,
            };
            crate::utils::cli_colors::colorIfAllowed(&text, code)
        };
        let context = context
            .filter(|s| !s.is_empty())
            .map(|s| format!("[{s}] "))
            .unwrap_or_default();
        let context = if colors && !context.is_empty() {
            crate::utils::cli_colors::yellow(&context)
        } else {
            context
        };
        let pid = colorize(format!(
            "[{}] {}  - ",
            self.options.prefix,
            std::process::id()
        ));
        let level = colorize(format!("{:>7}", entry.level.as_str().to_ascii_uppercase()));
        let mut line = format!(
            "{pid}{} {level} {context}{}",
            self.getTimestamp(),
            colorize(message)
        );
        if let Some(params) = params {
            line.push(' ');
            line.push_str(&Self::stringifyParams(params));
        }
        static PREVIOUS: Mutex<Option<Instant>> = Mutex::new(None);
        // Timestamp in publication order even when multiple workers log together.
        let (now, previous) = {
            let mut last = PREVIOUS.lock().unwrap();
            let now = Instant::now();
            (now, last.replace(now))
        };
        if self.options.timestamp {
            if let Some(previous) = previous {
                let diff = format!(
                    " +{}ms",
                    now.saturating_duration_since(previous).as_millis()
                );
                if colors {
                    line.push_str(&crate::utils::cli_colors::yellow(&diff));
                } else {
                    line.push_str(&diff);
                }
            }
        }
        if let Some(stack) = entry.stack.filter(|s| !s.is_empty()) {
            line.push_str(&format!("\n{stack}"));
        }
        line
    }
    pub(super) fn emitWithParams(
        &self,
        entry: LogEntry,
        params: Option<serde_json::Map<String, Value>>,
    ) {
        let mut params = params.map(Value::Object);
        if let (Some(redact), Some(fields)) = (&self.redactor, &mut params) {
            redact(fields);
        }
        self.emit(entry.level, self.format(entry, params.as_ref(), None));
    }
    fn emit(&self, level: LogLevel, line: String) {
        if let Some(writer) = &self.options.writer {
            writer(level, &line);
        } else if !self.options.forceConsole {
            use std::io::Write;
            if level == LogLevel::Error {
                let _ = writeln!(std::io::stderr().lock(), "{line}");
            } else {
                let _ = writeln!(std::io::stdout().lock(), "{line}");
            }
        } else if level == LogLevel::Error {
            eprintln!("{line}");
        } else {
            println!("{line}");
        }
    }
}
impl LoggerService for ConsoleLogger {
    fn structuredParams(&self) -> bool {
        self.options.structuredParams
    }
    fn setLogLevels(&self, levels: Vec<LogLevel>) {
        ConsoleLogger::setLogLevels(self, levels);
    }
    fn writeWithParams(&self, entry: LogEntry, params: Option<serde_json::Map<String, Value>>) {
        if !self.isLevelEnabled(entry.level) {
            return;
        }
        self.emitWithParams(entry, params);
    }
    fn write(&self, entry: LogEntry) {
        if self.isLevelEnabled(entry.level) {
            self.emit(entry.level, self.format(entry, None, None));
        }
    }
    fn isLevelEnabled(&self, level: LogLevel) -> bool {
        ConsoleLogger::isLevelEnabled(self, level)
    }
}
