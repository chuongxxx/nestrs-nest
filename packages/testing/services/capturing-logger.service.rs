use nest_common::{
    ConsoleLogger, ConsoleLoggerOptions, LOG_LEVELS, LogEntry, LogLevel, LoggerService,
};
use serde_json::{Map, Value};
use std::sync::Mutex;

#[derive(Clone, Debug)]
pub struct CapturedLog {
    pub level: LogLevel,
    pub message: Value,
    pub context: Option<String>,
    pub stack: Option<String>,
    pub params: Option<Map<String, Value>>,
    pub args: Vec<Value>,
}
#[derive(Default, Debug)]
pub struct CapturedLogFilter {
    pub level: Option<LogLevel>,
    pub message: Option<String>,
    pub context: Option<String>,
    pub params: Map<String, Value>,
}
pub trait CapturedLogMatcher {
    fn matches(&self, entry: &CapturedLog) -> bool;
}
impl<F: Fn(&CapturedLog) -> bool> CapturedLogMatcher for F {
    fn matches(&self, e: &CapturedLog) -> bool {
        self(e)
    }
}
impl CapturedLogMatcher for CapturedLogFilter {
    fn matches(&self, e: &CapturedLog) -> bool {
        self.level.is_none_or(|v| v == e.level)
            && self
                .context
                .as_ref()
                .is_none_or(|v| e.context.as_ref() == Some(v))
            && self
                .message
                .as_ref()
                .is_none_or(|v| e.message.as_str().is_some_and(|s| s.contains(v.as_str())))
            && self
                .params
                .iter()
                .all(|(k, v)| e.params.as_ref().and_then(|p| p.get(k)) == Some(v))
    }
}
#[derive(Default)]
pub struct CapturingLoggerOptions {
    pub console: ConsoleLoggerOptions,
    pub print: bool,
}
pub struct CapturingLogger {
    console: ConsoleLogger,
    print: bool,
    context: Option<String>,
    structured: bool,
    captured: Mutex<Vec<CapturedLog>>,
}
impl Default for CapturingLogger {
    fn default() -> Self {
        Self::new(Default::default())
    }
}
macro_rules! methods {($($name:ident=>$level:ident),*)=>{$(
 pub fn $name(&self,value:impl Into<Value>){self.writeArgs(LogLevel::$level,vec![value.into()])}
)*}}
impl CapturingLogger {
    pub fn new(mut options: CapturingLoggerOptions) -> Self {
        options
            .console
            .logLevels
            .get_or_insert_with(|| LOG_LEVELS.to_vec());
        Self {
            print: options.print,
            context: options.console.context.clone(),
            structured: options.console.structuredParams,
            console: ConsoleLogger::new(options.console),
            captured: Default::default(),
        }
    }
    methods!(log=>Log,error=>Error,warn=>Warn,debug=>Debug,verbose=>Verbose,fatal=>Fatal);
    pub fn entries(&self) -> Vec<CapturedLog> {
        self.captured.lock().unwrap().clone()
    }
    pub fn clear(&self) {
        self.captured.lock().unwrap().clear()
    }
    // User predicates can log or clear the capture while traversing a snapshot.
    pub fn filter(&self, m: impl CapturedLogMatcher) -> Vec<CapturedLog> {
        self.entries()
            .into_iter()
            .filter(|v| m.matches(v))
            .collect()
    }
    pub fn find(&self, m: impl CapturedLogMatcher) -> Option<CapturedLog> {
        self.entries().into_iter().find(|v| m.matches(v))
    }
    pub fn assertLogged(&self, m: impl CapturedLogMatcher) -> Result<CapturedLog, String> {
        let entries = self.entries();
        entries
            .iter()
            .find(|v| m.matches(v))
            .cloned()
            .ok_or_else(|| {
                format!(
                    "Expected a log entry, but none of the {} captured entries matched.{}",
                    entries.len(),
                    formatEntries(&entries)
                )
            })
    }
    pub fn assertNotLogged(&self, m: impl CapturedLogMatcher) -> Result<(), String> {
        let matches = self.filter(m);
        if matches.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "Expected no log entry, but {} matched.{}",
                matches.len(),
                formatEntries(&matches)
            ))
        }
    }
    fn capture(&self, e: LogEntry, params: Option<Map<String, Value>>, args: Vec<Value>) {
        if !self.console.isLevelEnabled(e.level) {
            return;
        }
        let entry = CapturedLog {
            level: e.level,
            message: e.message.clone(),
            context: e.context.clone().or_else(|| self.context.clone()),
            stack: e.stack.clone(),
            params: params.clone(),
            args,
        };
        self.captured.lock().unwrap().push(entry);
        if self.print {
            self.console.writeWithParams(e, params)
        }
    }
}
impl LoggerService for CapturingLogger {
    fn write(&self, e: LogEntry) {
        self.writeWithParams(e, None)
    }
    fn writeWithParams(&self, e: LogEntry, p: Option<Map<String, Value>>) {
        let mut args = vec![e.message.clone()];
        if let Some(p) = &p {
            args.push(Value::Object(p.clone()))
        }
        if let Some(v) = &e.stack {
            args.push(v.clone().into())
        }
        if let Some(v) = &e.context {
            args.push(v.clone().into())
        }
        self.capture(e, p, args)
    }
    fn writeArgs(&self, level: LogLevel, args: Vec<Value>) {
        if args.is_empty() || !self.isLevelEnabled(level) {
            return;
        }
        let mut end = args.len();
        let is_error = matches!(level, LogLevel::Error | LogLevel::Fatal);
        let mut context = self.context.clone();
        let mut stack = None;
        if end > 1
            && is_error
            && args[end - 1]
                .as_str()
                .is_some_and(ConsoleLogger::isStackFormat)
        {
            end -= 1;
            stack = args[end].as_str().map(str::to_owned)
        } else if end > 1 && args[end - 1].is_string() && context.is_none() {
            end -= 1;
            context = args[end].as_str().map(str::to_owned)
        }
        if is_error && stack.is_none() && end > 1 && args[end - 1].is_string() && context.is_some()
        {
            end -= 1;
            stack = args[end].as_str().map(str::to_owned)
        }
        let mut params = None;
        if self.structured {
            for v in &args[1..end] {
                if let Some(fields) = v.as_object() {
                    params.get_or_insert_with(Map::new).extend(fields.clone())
                }
            }
        }
        self.capture(
            LogEntry {
                level,
                message: args[0].clone(),
                context,
                stack,
            },
            params,
            args,
        );
    }
    fn setLogLevels(&self, levels: Vec<LogLevel>) {
        self.console.setLogLevels(levels)
    }
    fn isLevelEnabled(&self, l: LogLevel) -> bool {
        self.console.isLevelEnabled(l)
    }
}
fn formatEntries(entries: &[CapturedLog]) -> String {
    if entries.is_empty() {
        return String::new();
    }
    let omitted = entries.len().saturating_sub(50);
    let mut s = String::from("\nCaptured entries:");
    if omitted > 0 {
        s.push_str(&format!("\n  ({omitted} earlier entries omitted)"))
    }
    for e in &entries[omitted..] {
        s.push_str(&format!(
            "\n  {:?} [{}] {} {:?}",
            e.level,
            e.context.as_deref().unwrap_or(""),
            e.message,
            e.params
        ))
    }
    s
}
