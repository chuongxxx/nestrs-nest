use serde_json::Value;
use std::cmp::Ordering;
#[derive(Clone, Copy, Debug)]
pub struct PatternLimits {
    pub maxDepth: usize,
    pub maxKeys: usize,
    pub maxKeyLength: usize,
    pub maxValueLength: usize,
    pub maxTotalKeys: usize,
}
impl Default for PatternLimits {
    fn default() -> Self {
        Self {
            maxDepth: 5,
            maxKeys: 20,
            maxKeyLength: 256,
            maxValueLength: 4096,
            maxTotalKeys: 100,
        }
    }
}
fn too_long(s: &str, max: usize) -> bool {
    s.encode_utf16().nth(max).is_some()
}
fn compare(a: &str, b: &str) -> Ordering {
    match (a.is_ascii(), b.is_ascii()) {
        (false, true) => Ordering::Greater,
        (true, false) => Ordering::Less,
        (false, false) => a.encode_utf16().cmp(b.encode_utf16()),
        (true, true) => {
            const SPECIAL: &[u8] = b" _-,:;!?.'\"()[]{}@*/\\&#%\x60^+<=>|~$";
            let weight = |v: u8| {
                SPECIAL
                    .iter()
                    .position(|x| *x == v)
                    .unwrap_or(32 + v.to_ascii_lowercase() as usize)
            };
            a.bytes()
                .map(weight)
                .cmp(b.bytes().map(weight))
                .then_with(|| b.cmp(a))
        }
    }
}
fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}
fn number(n: &serde_json::Number) -> String {
    let v = n.as_f64().unwrap();
    if v == 0.0 {
        return "0".into();
    }
    if !(1e-6..1e21).contains(&v.abs()) {
        let e = format!("{v:e}");
        if v.abs() >= 1e21 {
            return e.replace('e', "e+");
        }
        return e;
    }
    v.to_string()
}
struct Walk {
    limits: PatternLimits,
    left: usize,
    strict: bool,
}
impl Walk {
    fn marker(&self, m: &str) -> Result<String, ()> {
        if self.strict { Err(()) } else { Ok(m.into()) }
    }
    fn visit(&mut self, v: &Value, depth: usize) -> Result<String, ()> {
        let count = match v {
            Value::Object(o) => o.len(),
            Value::Array(a) => a.len(),
            Value::String(s) if depth == 0 => {
                return Ok(if self.strict {
                    String::new()
                } else {
                    s.clone()
                });
            }
            Value::String(s) if too_long(s, self.limits.maxValueLength) => {
                return self.marker("[VALUE_TOO_LONG]");
            }
            _ if self.strict => return Ok(String::new()),
            Value::String(s) => return Ok(quote(s)),
            Value::Number(n) => return Ok(number(n)),
            _ => return Ok(v.to_string()),
        };
        if depth > self.limits.maxDepth {
            return self.marker("[MAX_DEPTH_REACHED]");
        }
        if count > self.limits.maxKeys {
            return self.marker("[TOO_MANY_KEYS]");
        }
        let mut fields: Vec<_> = match v {
            Value::Object(o) => {
                if o.keys().any(|s| too_long(s, self.limits.maxKeyLength)) {
                    return self.marker("[KEY_TOO_LONG]");
                }
                o.iter().map(|(k, v)| (k.clone(), v)).collect()
            }
            Value::Array(a) => a
                .iter()
                .enumerate()
                .map(|(i, v)| (i.to_string(), v))
                .collect(),
            _ => unreachable!(),
        };
        if fields
            .iter()
            .any(|(k, _)| too_long(k, self.limits.maxKeyLength))
        {
            return self.marker("[KEY_TOO_LONG]");
        }
        self.left = self.left.checked_sub(count).ok_or(())?;
        if !self.strict {
            fields.sort_by(|a, b| compare(&a.0, &b.0));
        }
        let mut out = String::new();
        for (key, value) in fields {
            let child = self.visit(value, depth + 1)?;
            if !self.strict {
                out.push(if out.is_empty() { '{' } else { ',' });
                out.push_str(&quote(&key));
                out.push(':');
                out.push_str(&child);
            }
        }
        if !self.strict {
            if out.is_empty() {
                out.push('{')
            }
            out.push('}')
        }
        Ok(out)
    }
}
pub fn exceedsPatternLimits(pattern: &Value) -> bool {
    let limits = PatternLimits::default();
    Walk {
        limits,
        left: limits.maxTotalKeys,
        strict: true,
    }
    .visit(pattern, 0)
    .is_err()
}
pub fn transformPatternToRouteWithLimits(pattern: &Value, limits: PatternLimits) -> String {
    Walk {
        limits,
        left: limits.maxTotalKeys,
        strict: false,
    }
    .visit(pattern, 0)
    .unwrap_or_else(|_| "[TOO_MANY_KEYS]".into())
}
pub fn transformPatternToRoute(pattern: &Value) -> String {
    transformPatternToRouteWithLimits(pattern, Default::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn ordered_keys_arrays_escape_and_numbers() {
        assert_eq!(
            transformPatternToRoute(&json!({"Z":1.0,"a":["x\n","\\\""],"é":1e-7,"A":-0.0})),
            "{\"a\":{\"0\":\"x\n\",\"1\":\"\\\\\\\"\"},\"A\":0,\"Z\":1,\"é\":1e-7}"
        );
    }
    #[test]
    fn markers_cannot_collide_with_quoted_values() {
        let huge = json!({"x":"😀".repeat(2049)});
        assert!(exceedsPatternLimits(&huge));
        assert_eq!(transformPatternToRoute(&huge), r#"{"x":[VALUE_TOO_LONG]}"#);
        assert_ne!(
            transformPatternToRoute(&huge),
            transformPatternToRoute(&json!({"x":"[VALUE_TOO_LONG]"}))
        );
        assert!(!exceedsPatternLimits(&json!("a".repeat(5000))));
        assert_eq!(
            transformPatternToRoute(&json!(vec![0; 21])),
            "[TOO_MANY_KEYS]"
        );
        assert_eq!(
            transformPatternToRoute(&json!({("x".repeat(257)):1})),
            "[KEY_TOO_LONG]"
        );
        let all = json!(vec![vec![0; 20]; 5]);
        assert!(exceedsPatternLimits(&all));
        assert_eq!(transformPatternToRoute(&all), "[TOO_MANY_KEYS]");
        let mut deep = json!({});
        for _ in 0..6 {
            deep = json!({"x":deep});
        }
        assert!(exceedsPatternLimits(&deep));
        assert!(transformPatternToRoute(&deep).contains("[MAX_DEPTH_REACHED]"));
    }
}
