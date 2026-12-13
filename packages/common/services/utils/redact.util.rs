use serde_json::Value;
use std::sync::Arc;
pub const DEFAULT_REDACT_CENSOR: &str = "[REDACTED]";
pub type Redactor = Arc<dyn Fn(&mut Value) + Send + Sync>;
#[derive(Clone)]
pub struct RedactOptions {
    pub paths: Vec<String>,
    pub censor: Value,
    pub remove: bool,
}
impl Default for RedactOptions {
    fn default() -> Self {
        Self {
            paths: Vec::new(),
            censor: Value::from(DEFAULT_REDACT_CENSOR),
            remove: false,
        }
    }
}

pub fn createRedactor(options: RedactOptions) -> Redactor {
    let paths: Vec<_> = options
        .paths
        .iter()
        .filter_map(|path| {
            let normalized = path.replace('[', ".").replace(']', "");
            let parts: Vec<_> = normalized
                .split('.')
                .map(|part| part.trim().trim_matches(['\'', '"']).to_lowercase())
                .filter(|part| !part.is_empty())
                .collect();
            (!parts.is_empty()).then_some(parts)
        })
        .collect();
    Arc::new(move |value| {
        if !paths.is_empty() {
            redactValue(value, &paths, &options, &mut Vec::new());
            // Keep explicit array indexes and wildcards accepted by NestRS.
            for path in &paths {
                if path.iter().any(|key| key == "*" || key.parse::<usize>().is_ok()) {
                    redactPath(value, path, &options);
                }
            }
        }
    })
}

fn redactValue(value: &mut Value, paths: &[Vec<String>], options: &RedactOptions, keys: &mut Vec<String>) {
    match value {
        Value::Object(fields) => fields.retain(|key, child| {
            keys.push(key.to_lowercase());
            let matched = paths.iter().any(|path| {
                keys.ends_with(path)
            });
            if matched {
                if !options.remove {
                    *child = options.censor.clone();
                }
            } else {
                redactValue(child, paths, options, keys);
            }
            keys.pop();
            !matched || !options.remove
        }),
        // Nest compares dotted paths to property names, ignoring array positions.
        Value::Array(items) => {
            for item in items {
                redactValue(item, paths, options, keys);
            }
        }
        _ => {}
    }
}

fn redactPath(value: &mut Value, path: &[String], options: &RedactOptions) {
    let Some((key, rest)) = path.split_first() else {
        return;
    };
    let wildcard = key == "*";
    match value {
        Value::Object(values) if rest.is_empty() && options.remove => {
            if wildcard {
                values.clear();
            } else {
                values.retain(|name, _| name.to_lowercase() != *key);
            }
        }
        Value::Object(values) if wildcard => {
            for child in values.values_mut() {
                redactChild(child, rest, options);
            }
        }
        Value::Object(values) => {
            for (_, child) in values.iter_mut().filter(|(name, _)| name.to_lowercase() == *key) {
                redactChild(child, rest, options);
            }
        }
        Value::Array(values) if wildcard => {
            for child in values {
                redactChild(child, rest, options);
            }
        }
        Value::Array(values) => {
            if let Some(child) = key
                .parse::<usize>()
                .ok()
                .and_then(|index| values.get_mut(index))
            {
                redactChild(child, rest, options);
            }
        }
        _ => {}
    }
}
fn redactChild(child: &mut Value, path: &[String], options: &RedactOptions) {
    if path.is_empty() {
        *child = if options.remove {
            Value::Null
        } else {
            options.censor.clone()
        };
    } else {
        redactPath(child, path, options);
    }
}
