use super::{
    assign_to_object_util::assignToObject,
    constants::REPL_INITIALIZED_MESSAGE,
    repl_context::{ReplContext, ReplScope},
    repl_interfaces::{ReplFunctionClass, ReplValue},
    repl_native_commands::listAllCommands,
};
use crate::{
    injector::abstract_instance_resolver::InstanceResult,
    interfaces::module_definition_interface::IntoModuleDefinition,
    nest_application_context::NestApplicationContext,
    nest_factory::{NestFactory, NestFactoryOptions},
};
use std::io::{BufRead, Write};
pub struct ReplOptions {
    pub prompt: String,
    pub factory: NestFactoryOptions,
    pub nativeFunctions: Vec<ReplFunctionClass>,
}
impl Default for ReplOptions {
    fn default() -> Self {
        Self {
            prompt: "> ".into(),
            factory: NestFactoryOptions::embedded(),
            nativeFunctions: Vec::new(),
        }
    }
}
pub struct ReplServer {
    pub context: ReplContext,
    pub prompt: String,
    root: NestApplicationContext,
    exited: bool,
    pub scope: ReplScope,
}
impl ReplServer {
    pub fn new(app: NestApplicationContext, options: ReplOptions) -> Self {
        // EOF, .exit and explicit close all release one console session.
        let _ = app.useSingleShutdown();
        let context = ReplContext::new(app.clone(), options.nativeFunctions);
        let mut scope = ReplScope::new();
        assignToObject(&mut scope, &context.globalScope);
        Self {
            root: app,
            exited: false,
            context,
            prompt: options.prompt,
            scope,
        }
    }
    pub fn reset(&mut self) {
        self.context.app = self.root.clone();
        self.context.clearContexts();
        self.context.refresh();
        self.scope.clear();
        assignToObject(&mut self.scope, &self.context.globalScope);
    }
    pub fn refresh(&mut self) {
        self.context.refresh();
        self.scope.clear();
        assignToObject(&mut self.scope, &self.context.globalScope);
    }
    /// Deliberately a native command shell, not JavaScript evaluation.
    pub async fn execute(&mut self, line: &str) -> Result<ReplValue, String> {
        if self.exited {
            return Err("REPL session is closed".into());
        }
        let (name, arguments) = parse_command(line, 0)?;
        let args = resolve_args(&self.context, arguments).await?;
        match name.as_str() {
            "" => Ok(ReplValue::Empty),
            ".clear" => {
                if !args.is_empty() {
                    return Err(".clear takes no arguments".into());
                }
                self.reset();
                Ok(ReplValue::Empty)
            }
            ".exit" => {
                if !args.is_empty() {
                    return Err(".exit takes no arguments".into());
                }
                self.close().await?;
                self.exited = true;
                Ok(ReplValue::Empty)
            }
            ".help" => {
                if args.is_empty() {
                    let help = self.context.invoke("help", &[]).await?;
                    if let ReplValue::Text(help) = help {
                        return Ok(ReplValue::Text(format!("{}\n{help}", listAllCommands())));
                    }
                    Ok(help)
                } else if let [name] = args.as_slice() {
                    let commands = super::repl_native_commands::defineDefaultCommandsOnRepl();
                    if let Some(description) = commands
                        .get(name.as_str())
                        .or_else(|| commands.get(format!(".{name}").as_str()))
                    {
                        return Ok(ReplValue::Text(format!("{name}: {description}")));
                    }
                    self.context.invoke(&format!("{name}.help"), &[]).await
                } else {
                    Err(".help expects at most one argument".into())
                }
            }
            _ => {
                let result = self.context.invoke(&name, &args).await?;
                if let ReplValue::Context(selected) = &result {
                    self.context.app = selected.clone();
                }
                Ok(result)
            }
        }
    }
    pub async fn close(&self) -> Result<(), String> {
        self.root.close(None).await
    }
    /// Blocking I/O is isolated from the async runtime: call run on a dedicated
    /// console thread. EOF/exit/error closes the application once.
    pub fn run(&mut self, input: impl BufRead, mut output: impl Write) -> Result<(), String> {
        let result = (|| -> Result<(), String> {
            writeln!(output, "{REPL_INITIALIZED_MESSAGE}").map_err(|e| e.to_string())?;
            let mut lines = input.lines();
            while !self.exited {
                write!(output, "{}", self.prompt)
                    .and_then(|_| output.flush())
                    .map_err(|e| e.to_string())?;
                let Some(line) = lines.next() else { break };
                let line = line.map_err(|e| e.to_string())?;
                if line.trim() == ".exit" {
                    break;
                }
                match crate::injector::instance_loader::block_on(self.execute(&line)) {
                    Ok(ReplValue::Text(text)) => writeln!(output, "{text}"),
                    Ok(ReplValue::Instance(InstanceResult::One(v))) => {
                        writeln!(output, "{}", display_instance(&v))
                    }
                    Ok(ReplValue::Instance(InstanceResult::Each(v))) => {
                        writeln!(output, "{} instances", v.len())
                    }
                    Ok(ReplValue::Context(_)) => writeln!(output, "Module selected"),
                    Ok(ReplValue::Empty) => Ok(()),
                    Err(e) => writeln!(output, "Error: {e}"),
                }
                .map_err(|e| e.to_string())?;
            }
            Ok(())
        })();
        let closed = crate::injector::instance_loader::block_on(self.close());
        self.exited = true;
        result.and(closed)
    }
    /// Move the entire console session onto a dedicated OS thread, leaving the caller free.
    pub fn runOnThread(
        mut self,
        input: impl BufRead + Send + 'static,
        output: impl Write + Send + 'static,
    ) -> std::thread::JoinHandle<Result<(), String>> {
        std::thread::spawn(move || self.run(input, output))
    }
}
fn display_instance(instance: &crate::injector::instance_wrapper::Instance) -> String {
    if let Some(v) = instance.downcast_ref::<String>() {
        return format!("{v:?}");
    }
    if let Some(v) = instance.downcast_ref::<i64>() {
        return v.to_string();
    }
    if let Some(v) = instance.downcast_ref::<bool>() {
        return v.to_string();
    }
    format!("Native instance ({:?})", instance.as_ref().type_id())
}
enum Argument {
    Literal(String),
    Call(String, Vec<Argument>),
}

// Parse the entire expression before executing commands. Evaluate operands in
// source order, just as in a direct call. Never reinterpret quoted user data.
async fn resolve_args(ctx: &ReplContext, args: Vec<Argument>) -> Result<Vec<String>, String> {
    let mut values = Vec::with_capacity(args.len());
    for arg in args {
        let value = match arg {
            Argument::Literal(value) => value,
            Argument::Call(name, args) => {
                let inputs = Box::pin(resolve_args(ctx, args)).await?;
                match ctx.invoke(&name, &inputs).await? {
                    ReplValue::Text(value) => value,
                    ReplValue::Instance(result) => {
                        let instance = result.one()?;
                        instance
                            .downcast_ref::<String>()
                            .cloned()
                            .or_else(|| instance.downcast_ref::<&str>().map(|s| s.to_string()))
                            .ok_or("nested provider must return a string token")?
                    }
                    _ => return Err("command does not produce an argument".into()),
                }
            }
        };
        values.push(value);
    }
    Ok(values)
}
fn parse_command(input: &str, depth: usize) -> Result<(String, Vec<Argument>), String> {
    if depth > 32 {
        return Err("command nesting exceeds 32 levels".into());
    }
    let input = input.trim();
    if input.is_empty() {
        return Ok((String::new(), vec![]));
    }
    let end = input
        .find(|c: char| c.is_whitespace() || c == '(')
        .unwrap_or(input.len());
    let name = &input[..end];
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_.$".contains(c))
    {
        return Err("invalid command name".into());
    }
    if depth > 0 && name.starts_with('.') {
        return Err("session commands cannot be nested".into());
    }
    let rest = input[end..].trim();
    let (args, parenthesized) = if let Some(rest) = rest.strip_prefix('(') {
        (rest.strip_suffix(')').ok_or("unclosed command")?, true)
    } else {
        (rest, false)
    };
    let mut words = Vec::new();
    let mut start = 0;
    let mut quote = None;
    let mut escaped = false;
    let mut nesting = 0usize;
    let mut call = false;
    let mut literal = String::new();
    for (pos, ch) in args
        .char_indices()
        .chain(std::iter::once((args.len(), ',')))
    {
        if escaped {
            literal.push(ch);
            escaped = false;
        } else if let Some(q) = quote {
            if ch == q {
                quote = None;
            } else if ch == '\\' {
                escaped = true;
            } else {
                literal.push(ch);
            }
        } else if matches!(ch, '\'' | '"') {
            quote = Some(ch);
        } else if parenthesized && ch == '(' {
            nesting += 1;
            call = true;
        } else if parenthesized && ch == ')' {
            nesting = nesting
                .checked_sub(1)
                .ok_or("unexpected closing parenthesis")?;
        } else if nesting == 0
            && (pos == args.len()
                || (parenthesized && ch == ',')
                || (!parenthesized && ch.is_whitespace()))
        {
            let raw = args[start..pos].trim();
            if raw.is_empty() {
                if parenthesized && (!words.is_empty() || pos < args.len()) {
                    return Err("empty argument".into());
                }
            } else if call {
                let (name, nested) = parse_command(raw, depth + 1)?;
                words.push(Argument::Call(name, nested));
            } else {
                let text = if raw.starts_with(['\'', '"']) && raw.ends_with(['\'', '"']) {
                    let before = args[start..pos].len() - args[start..pos].trim_start().len();
                    let after = args[start..pos].len() - args[start..pos].trim_end().len();
                    &literal[before..literal.len() - after]
                } else {
                    literal.trim()
                };
                words.push(Argument::Literal(text.to_owned()));
            }
            literal.clear();
            start = pos + ch.len_utf8();
            call = false;
        } else {
            literal.push(ch);
        }
    }
    if quote.is_some() || escaped || nesting != 0 {
        return Err("unclosed argument".into());
    }
    Ok((name.to_owned(), words))
}
pub async fn repl<Kind>(
    module: impl IntoModuleDefinition<Kind>,
    options: ReplOptions,
) -> Result<ReplServer, String> {
    let app = NestFactory::createApplicationContext(module, options.factory.clone()).await?;
    Ok(ReplServer::new(app, options))
}
