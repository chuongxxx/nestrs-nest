use crate::adapters::HttpValue;
use std::collections::{BTreeMap, HashSet};
type Options = BTreeMap<String, HttpValue>;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResolvedSecurityHeaders {
    pub headers: Vec<(String, String)>,
    pub removeHeaders: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecurityHeadersConfigurationError(pub String);
impl std::fmt::Display for SecurityHeadersConfigurationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Invalid security headers configuration: {}", self.0)
    }
}
impl std::error::Error for SecurityHeadersConfigurationError {}
type R<T> = Result<T, SecurityHeadersConfigurationError>;
fn fail<T>(s: impl Into<String>) -> R<T> {
    Err(SecurityHeadersConfigurationError(s.into()))
}
pub const DEFAULT_CONTENT_SECURITY_POLICY_DIRECTIVES: &[(&str, &[&str])] = &[
    ("default-src", &["'self'"]),
    ("base-uri", &["'self'"]),
    ("font-src", &["'self'", "https:", "data:"]),
    ("form-action", &["'self'"]),
    ("frame-ancestors", &["'self'"]),
    ("img-src", &["'self'", "data:"]),
    ("object-src", &["'none'"]),
    ("script-src", &["'self'"]),
    ("script-src-attr", &["'none'"]),
    ("style-src", &["'self'", "https:", "'unsafe-inline'"]),
    ("upgrade-insecure-requests", &[]),
];
const OPTION_KEYS: &[(&str, &[&str], bool)] = &[
    (
        "contentSecurityPolicy",
        &["directives", "reportOnly", "useDefaults"],
        true,
    ),
    ("crossOriginEmbedderPolicy", &["policy"], false),
    ("crossOriginOpenerPolicy", &["policy"], true),
    ("crossOriginResourcePolicy", &["policy"], true),
    ("originAgentCluster", &[], true),
    ("referrerPolicy", &["policy"], true),
    (
        "strictTransportSecurity",
        &["includeSubDomains", "maxAge", "preload"],
        true,
    ),
    ("xContentTypeOptions", &[], true),
    ("xDnsPrefetchControl", &["allow"], true),
    ("xDownloadOptions", &[], true),
    ("xFrameOptions", &["action"], true),
    (
        "xPermittedCrossDomainPolicies",
        &["permittedPolicies"],
        true,
    ),
    ("xPoweredBy", &[], true),
    ("xXssProtection", &[], true),
];
fn received(value: &HttpValue) -> String {
    nest_common::contracts::streaming_body::json(value).unwrap_or_else(|_| "null".into())
}
fn choices(keys: &[&str]) -> String {
    keys.iter()
        .map(|key| format!("{key:?}"))
        .collect::<Vec<_>>()
        .join(", ")
}
fn readOption(options: &Options, name: &str, keys: &[&str], enabled: bool) -> R<Option<Options>> {
    match options.get(name) {
        None => Ok(enabled.then(Options::new)),
        Some(HttpValue::Bool(b)) => Ok(b.then(Options::new)),
        Some(HttpValue::Object(m)) if !keys.is_empty() => {
            if let Some(k) = m.keys().find(|k| !keys.contains(&k.as_str())) {
                return fail(format!(
                    "unknown option \"{name}.{k}\" (expected {}).",
                    choices(keys)
                ));
            }
            Ok(Some(m.clone()))
        }
        Some(value) => {
            let suffix = if keys.is_empty() { "" } else { " or an object" };
            fail(format!(
                "{name} must be a boolean{suffix}, received {}.",
                received(value)
            ))
        }
    }
}
fn readBoolean(m: &Options, option: &str, key: &str, fallback: bool) -> R<bool> {
    match m.get(key) {
        None => Ok(fallback),
        Some(HttpValue::Bool(b)) => Ok(*b),
        Some(value) => fail(format!(
            "{option}.{key} must be a boolean, received {}.",
            received(value)
        )),
    }
}
fn pick(option: &str, value: Option<&HttpValue>, allowed: &[&str], fallback: &str) -> R<String> {
    match value {
        None => Ok(fallback.into()),
        Some(HttpValue::String(s)) if allowed.contains(&s.as_str()) => Ok(s.clone()),
        Some(value) => fail(format!(
            "{option} must be one of {}, received {}.",
            choices(allowed),
            received(value)
        )),
    }
}
fn normalizeDirectiveName(raw: &str) -> R<String> {
    let mut s = String::new();
    for c in raw.chars() {
        if c.is_ascii_uppercase() {
            s.push('-');
            s.push(c.to_ascii_lowercase());
        } else if c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' {
            s.push(c)
        } else {
            return fail(format!(
                r#""{raw}" is not a valid Content-Security-Policy directive name (expected camelCase, e.g. "scriptSrc", or lower-case kebab-case, e.g. "script-src")."#
            ));
        }
    }
    if !s.starts_with(|c: char| c.is_ascii_lowercase()) || s.ends_with('-') || s.contains("--") {
        return fail(format!(
            r#""{raw}" is not a valid Content-Security-Policy directive name (expected camelCase, e.g. "scriptSrc", or lower-case kebab-case, e.g. "script-src")."#
        ));
    }
    Ok(s)
}
fn normalizeDirectiveValue(name: &str, value: &HttpValue) -> R<Option<Vec<String>>> {
    let values = match value {
        HttpValue::Null | HttpValue::Bool(false) => return Ok(None),
        HttpValue::Bool(true) => return Ok(Some(vec![])),
        HttpValue::String(_) => std::slice::from_ref(value),
        HttpValue::Array(v) => v.as_slice(),
        _ => {
            return fail(format!(
                r#"Content-Security-Policy directive "{name}" must be a string, a list of strings, a boolean or null."#
            ));
        }
    };
    let mut result = Vec::with_capacity(values.len());
    for item in values {
        let s = match item {
            HttpValue::String(s)
                if !s
                    .trim_matches(nest_common::utils::shared::isJsWhitespace)
                    .is_empty() =>
            {
                s
            }
            _ => {
                return fail(format!(
                    r#"Content-Security-Policy directive "{name}" contains an empty or non-string value."#
                ));
            }
        };
        if s.bytes()
            .any(|b| !(32..=126).contains(&b) || b == b';' || b == b',')
        {
            return fail(format!(
                r#"Content-Security-Policy directive "{name}" contains an invalid value {}: ";", "," and control or non-ASCII characters are not allowed."#,
                received(item)
            ));
        }
        for token in s.split_ascii_whitespace() {
            let t = token.to_ascii_lowercase();
            if [
                "self",
                "none",
                "strict-dynamic",
                "report-sample",
                "inline-speculation-rules",
                "unsafe-inline",
                "unsafe-eval",
                "unsafe-hashes",
                "wasm-unsafe-eval",
                "unsafe-allow-redirects",
            ]
            .contains(&t.as_str())
                || ["nonce-", "sha256-", "sha384-", "sha512-"].iter().any(|p| {
                    t.strip_prefix(*p).is_some_and(|suffix| {
                        !suffix.is_empty()
                            && suffix
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"+/_=-".contains(&b))
                    })
                })
            {
                return fail(format!(
                    r#"Content-Security-Policy directive "{name}" contains {}: keywords, nonces and hashes must be single-quoted (e.g. "'self'")."#,
                    received(item)
                ));
            }
        }
        result.push(s.trim().into());
    }
    Ok(Some(result))
}
pub fn serializeContentSecurityPolicy(options: &Options) -> R<String> {
    let defaults = match options.get("useDefaults") {
        Some(HttpValue::Bool(value)) => *value,
        None => true,
        _ => return fail("contentSecurityPolicy.useDefaults must be a boolean."),
    };
    let directives = match options.get("directives") {
        Some(HttpValue::Object(m)) => Some(m),
        Some(_) => return fail("contentSecurityPolicy.directives must be an object."),
        None => None,
    };
    serializeOrderedContentSecurityPolicy(
        defaults,
        directives
            .into_iter()
            .flatten()
            .map(|(key, value)| (key.as_str(), value)),
    )
}

/// Preserve JS insertion order when the caller has an ordered directive list.
pub fn serializeOrderedContentSecurityPolicy<'a>(
    use_defaults: bool,
    directives: impl IntoIterator<Item = (&'a str, &'a HttpValue)>,
) -> R<String> {
    let mut result: Vec<(String, Vec<String>)> = vec![];
    if use_defaults {
        result.extend(
            DEFAULT_CONTENT_SECURITY_POLICY_DIRECTIVES
                .iter()
                .map(|(k, v)| (k.to_string(), v.iter().map(|x| x.to_string()).collect())),
        );
    }
    let mut removed = HashSet::new();
    let mut seen = HashSet::new();
    for (k, v) in directives {
        let name = normalizeDirectiveName(k)?;
        if !seen.insert(name.clone()) {
            return fail(format!(
                "Content-Security-Policy directive {name:?} is set twice."
            ));
        }
        match normalizeDirectiveValue(&name, v)? {
            None => {
                removed.insert(name.clone());
                result.retain(|(n, _)| n != &name);
            }
            Some(values) => {
                if let Some((_, old)) = result.iter_mut().find(|(n, _)| n == &name) {
                    *old = values;
                } else {
                    result.push((name, values));
                }
            }
        }
    }
    if !result.iter().any(|(k, _)| k == "default-src") && !removed.contains("default-src") {
        return fail(
            r#"Content-Security-Policy needs a "default-src" directive. Set "defaultSrc: null" to omit it deliberately."#,
        );
    }
    if result.is_empty() {
        return fail("Content-Security-Policy has no directives.");
    }
    Ok(result
        .into_iter()
        .map(|(n, v)| {
            if v.is_empty() {
                n
            } else {
                format!("{n} {}", v.join(" "))
            }
        })
        .collect::<Vec<_>>()
        .join(";"))
}
fn resolveReferrerPolicy(value: Option<&HttpValue>) -> R<String> {
    let Some(value) = value else {
        return Ok("no-referrer".into());
    };
    let items = match value {
        HttpValue::Array(v) if !v.is_empty() => v.as_slice(),
        HttpValue::String(_) => std::slice::from_ref(value),
        _ => return fail("referrerPolicy.policy must be a token or a non-empty list."),
    };
    let mut result = vec![];
    for v in items {
        let s = pick(
            "referrerPolicy.policy",
            Some(v),
            &[
                "",
                "no-referrer",
                "no-referrer-when-downgrade",
                "same-origin",
                "origin",
                "strict-origin",
                "origin-when-cross-origin",
                "strict-origin-when-cross-origin",
                "unsafe-url",
            ],
            "",
        )?;
        if result.contains(&s) {
            return fail(format!(
                "referrerPolicy.policy contains {s:?} more than once."
            ));
        }
        result.push(s);
    }
    Ok(result.join(","))
}
fn resolveHsts(option: &Options) -> R<String> {
    let age = match option.get("maxAge") {
        None | Some(HttpValue::Null) => "31536000".to_owned(),
        Some(HttpValue::Number(n)) if n.is_finite() && *n >= 0. => {
            received(&HttpValue::Number(n.floor()))
        }
        Some(HttpValue::Integer(n)) if *n >= 0 => n.to_string(),
        Some(HttpValue::Unsigned(n)) => n.to_string(),
        Some(value) => {
            return fail(format!(
                "strictTransportSecurity.maxAge must be a non-negative number of seconds, received {}.",
                received(value)
            ));
        }
    };
    let mut s = format!("max-age={age}");
    if readBoolean(option, "strictTransportSecurity", "includeSubDomains", true)? {
        s.push_str("; includeSubDomains");
    }
    if readBoolean(option, "strictTransportSecurity", "preload", false)? {
        s.push_str("; preload");
    }
    Ok(s)
}
pub fn resolveSecurityHeaders(options: &Options) -> R<ResolvedSecurityHeaders> {
    for name in options.keys() {
        if !OPTION_KEYS.iter().any(|(k, _, _)| k == name) {
            let replacement = match name.as_str() {
                "dnsPrefetchControl" => Some("xDnsPrefetchControl"),
                "frameguard" => Some("xFrameOptions"),
                "hidePoweredBy" => Some("xPoweredBy"),
                "hsts" => Some("strictTransportSecurity"),
                "ieNoOpen" => Some("xDownloadOptions"),
                "noSniff" => Some("xContentTypeOptions"),
                "permittedCrossDomainPolicies" => Some("xPermittedCrossDomainPolicies"),
                "xssFilter" => Some("xXssProtection"),
                _ => None,
            };
            return fail(match replacement {
                Some(current) => {
                    format!("unknown option {name:?} (helmet's legacy name, use {current:?}).")
                }
                None => format!("unknown option {name:?}."),
            });
        }
    }
    let mut result = ResolvedSecurityHeaders::default();
    for (name, keys, enabled) in OPTION_KEYS {
        let Some(m) = readOption(options, name, keys, *enabled)? else {
            continue;
        };
        let (header, value) = match *name {
            "contentSecurityPolicy" => (
                if readBoolean(&m, "contentSecurityPolicy", "reportOnly", false)? {
                    "Content-Security-Policy-Report-Only"
                } else {
                    "Content-Security-Policy"
                },
                serializeContentSecurityPolicy(&m)?,
            ),
            "crossOriginEmbedderPolicy" => (
                "Cross-Origin-Embedder-Policy",
                pick(
                    "crossOriginEmbedderPolicy.policy",
                    m.get("policy"),
                    &["require-corp", "credentialless", "unsafe-none"],
                    "require-corp",
                )?,
            ),
            "crossOriginOpenerPolicy" => (
                "Cross-Origin-Opener-Policy",
                pick(
                    "crossOriginOpenerPolicy.policy",
                    m.get("policy"),
                    &[
                        "same-origin",
                        "same-origin-allow-popups",
                        "noopener-allow-popups",
                        "unsafe-none",
                    ],
                    "same-origin",
                )?,
            ),
            "crossOriginResourcePolicy" => (
                "Cross-Origin-Resource-Policy",
                pick(
                    "crossOriginResourcePolicy.policy",
                    m.get("policy"),
                    &["same-origin", "same-site", "cross-origin"],
                    "same-origin",
                )?,
            ),
            "originAgentCluster" => ("Origin-Agent-Cluster", "?1".into()),
            "referrerPolicy" => ("Referrer-Policy", resolveReferrerPolicy(m.get("policy"))?),
            "strictTransportSecurity" => ("Strict-Transport-Security", resolveHsts(&m)?),
            "xContentTypeOptions" => ("X-Content-Type-Options", "nosniff".into()),
            "xDnsPrefetchControl" => (
                "X-DNS-Prefetch-Control",
                if readBoolean(&m, "xDnsPrefetchControl", "allow", false)? {
                    "on"
                } else {
                    "off"
                }
                .into(),
            ),
            "xDownloadOptions" => ("X-Download-Options", "noopen".into()),
            "xFrameOptions" => {
                let value = m.get("action").map(|v| match v {
                    HttpValue::String(s) => HttpValue::String(s.to_ascii_lowercase()),
                    v => v.clone(),
                });
                (
                    "X-Frame-Options",
                    pick(
                        "xFrameOptions.action",
                        value.as_ref(),
                        &["deny", "sameorigin"],
                        "sameorigin",
                    )?
                    .to_ascii_uppercase(),
                )
            }
            "xPermittedCrossDomainPolicies" => (
                "X-Permitted-Cross-Domain-Policies",
                pick(
                    "xPermittedCrossDomainPolicies.permittedPolicies",
                    m.get("permittedPolicies"),
                    &["none", "master-only", "by-content-type", "all"],
                    "none",
                )?,
            ),
            "xPoweredBy" => {
                result.removeHeaders.push("X-Powered-By".into());
                continue;
            }
            "xXssProtection" => ("X-XSS-Protection", "0".into()),
            _ => return fail("unknown option"),
        };
        result.headers.push((header.into(), value));
    }
    Ok(result)
}
