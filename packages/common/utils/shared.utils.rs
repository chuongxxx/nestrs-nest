use crate::HttpValue;

pub fn isJsWhitespace(c: char) -> bool {
    (c.is_whitespace() && c != '\u{85}') || c == '\u{feff}'
}

pub fn isObject(value: &HttpValue) -> bool {
    matches!(
        value,
        HttpValue::Object(_) | HttpValue::Array(_) | HttpValue::Bytes(_)
    )
}
pub fn isPlainObject(value: &HttpValue) -> bool {
    matches!(value, HttpValue::Object(_))
}
pub fn isString(value: &HttpValue) -> bool {
    matches!(value, HttpValue::String(_))
}
pub fn isNumber(value: &HttpValue) -> bool {
    matches!(
        value,
        HttpValue::Number(_) | HttpValue::Integer(_) | HttpValue::Unsigned(_)
    )
}
pub fn isUndefined<T>(value: Option<&T>) -> bool {
    value.is_none()
}
pub fn isNil(value: Option<&HttpValue>) -> bool {
    value.is_none_or(|value| matches!(value, HttpValue::Null))
}
pub fn isConstructor(value: &str) -> bool {
    value == "constructor"
}
pub fn isEmpty(value: &HttpValue) -> bool {
    matches!(value, HttpValue::Null) || isEmptyArray(value)
}
pub fn isEmptyArray(value: &HttpValue) -> bool {
    matches!(value, HttpValue::Array(values) if values.is_empty())
}
pub fn addLeadingSlash(path: &str) -> String {
    if path.is_empty() || path.starts_with('/') || path.starts_with("{/") {
        path.to_owned()
    } else {
        format!("/{path}")
    }
}
pub fn normalizePath(path: &str) -> String {
    let mut normalized = String::from("/");
    for ch in path.trim_end_matches('/').chars() {
        if ch != '/' || !normalized.ends_with('/') {
            normalized.push(ch);
        }
    }
    if path.starts_with("{/") {
        normalized.remove(0);
    }
    normalized
}
pub fn stripEndSlash(path: &str) -> &str {
    path.strip_suffix('/').unwrap_or(path)
}

/// Rust classifies erased callbacks by their published contract. An
/// arbitrary closure must be coerced to its callback type before erasure.
pub fn isFunction(value: &crate::Instance) -> bool {
    use crate::contracts::{
        guard::Guard,
        instance::ProviderFactory,
        interceptor::NestInterceptor,
        middleware::{Middleware, MiddlewareNext},
        parameter_decorator::CustomParamFactory,
        pipe::PipeTransform,
    };
    value.is::<ProviderFactory>()
        || value.is::<PipeTransform>()
        || value.is::<Guard>()
        || value.is::<Middleware>()
        || value.is::<MiddlewareNext>()
        || value.is::<CustomParamFactory>()
        || value.is::<NestInterceptor>()
        || value.is::<crate::CallHandler>()
}
pub fn isSymbol(token: &crate::InjectionToken) -> bool {
    matches!(token, crate::InjectionToken::Symbol(_))
}
