pub use nest_core::adapters::http_server::{decode, getCharset, parseLimit};
pub use nest_core::adapters::{BodyParserType, HttpBodyDecoder, HttpBodyParserOptions};

use nest_core::adapters::HttpRequest;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeMatch {
    NoBody,
    Mismatch,
    Matched(String),
}
fn normalize(value: &str) -> String {
    let lower = value.to_ascii_lowercase();
    match lower.as_str() {
        "urlencoded" => "application/x-www-form-urlencoded".into(),
        "multipart" => "multipart/*".into(),
        "json" => "application/json".into(),
        "text" | "txt" => "text/plain".into(),
        "html" => "text/html".into(),
        "xml" => "application/xml".into(),
        "bin" => "application/octet-stream".into(),
        "png" => "image/png".into(),
        "jpg" | "jpeg" => "image/jpeg".into(),
        "pdf" => "application/pdf".into(),
        s if s.starts_with('+') => format!("*/*{s}"),
        _ => lower,
    }
}
pub fn matchRequestType(req: &HttpRequest, types: &[&str]) -> TypeMatch {
    if req.header("transfer-encoding").is_none() && req.header("content-length").is_none() {
        return TypeMatch::NoBody;
    }
    let media = req
        .header("content-type")
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let Some((kind, sub)) = media.split_once('/') else {
        return TypeMatch::Mismatch;
    };
    if kind.is_empty() || sub.is_empty() || sub.contains('/') {
        return TypeMatch::Mismatch;
    }
    if types.is_empty() {
        return TypeMatch::Matched(media);
    }
    for &t in types {
        let normalized = normalize(t);
        let Some((a, b)) = normalized.split_once('/') else {
            continue;
        };
        if (a == "*" || a == kind)
            && (b == "*"
                || b == sub
                || b.strip_prefix("*+").is_some_and(|suffix| {
                    sub.rsplit_once('+')
                        .is_some_and(|(prefix, v)| !prefix.is_empty() && v == suffix)
                }))
        {
            return TypeMatch::Matched(if normalized.contains('*') {
                media
            } else {
                t.to_owned()
            });
        }
    }
    TypeMatch::Mismatch
}
pub fn createTypeMatcher(
    types: Option<Vec<String>>,
    default_type: &str,
) -> impl Fn(&HttpRequest) -> bool + Send + Sync + use<> {
    let types = types.unwrap_or_else(|| vec![default_type.to_owned()]);
    let plain = types
        .iter()
        .all(|s| s.contains('/') && !s.contains(['*', '+']));
    move |req| {
        if plain {
            return req.header("content-type").is_some_and(|v| {
                types
                    .iter()
                    .any(|t| t.eq_ignore_ascii_case(v.split(';').next().unwrap_or("").trim()))
            });
        }
        !matches!(
            matchRequestType(req, &types.iter().map(String::as_str).collect::<Vec<_>>()),
            TypeMatch::Mismatch
        )
    }
}
#[derive(Clone, Debug)]
pub struct VerifyError {
    pub status: u16,
    pub statusCode: u16,
    pub expose: bool,
    pub kind: String,
    pub message: String,
    pub body: Vec<u8>,
}
pub fn toVerifyError(
    message: impl Into<String>,
    status: Option<u16>,
    kind: Option<&str>,
    body: Vec<u8>,
) -> VerifyError {
    let status = status.filter(|s| (400..600).contains(s)).unwrap_or(403);
    VerifyError {
        status,
        statusCode: status,
        expose: status < 500,
        kind: kind
            .filter(|s| !s.is_empty())
            .unwrap_or("entity.verify.failed")
            .into(),
        message: message.into(),
        body,
    }
}
