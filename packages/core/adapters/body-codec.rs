use super::{HttpValue, parse_form};
use crate::{HttpError, helpers::json_value::from_json};
use nest_common::{BadRequestException, HttpException, HttpExceptionOptions};
use std::{fmt, sync::Arc};

pub fn parseLimit(input: &str) -> Result<usize, String> {
    let input = input.trim();
    let end = input
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(input.len());
    let (number, unit) = input.split_at(end);
    let err = || format!("Invalid body size limit: {input}");
    let power = match unit.trim_start().to_ascii_lowercase().as_str() {
        "" | "b" => 0,
        "kb" => 1,
        "mb" => 2,
        "gb" => 3,
        "tb" => 4,
        "pb" => 5,
        _ => return Err(err()),
    };
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if whole.is_empty() || number.ends_with('.') || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return Err(err());
    }
    let factor = 1024u128.pow(power);
    let whole = whole
        .parse::<u128>()
        .map_err(|_| err())?
        .checked_mul(factor)
        .ok_or_else(err)?;
    // Scale decimal digits from the right, retaining only whole bytes.
    let partial = fraction.bytes().rev().fold(0u128, |carry, d| {
        (carry + u128::from(d - b'0') * factor) / 10
    });
    usize::try_from(whole.checked_add(partial).ok_or_else(err)?).map_err(|_| err())
}
pub fn getCharset(header: &str) -> Option<String> {
    let media = header.parse::<mime::Mime>().ok()?;
    media
        .get_param(mime::CHARSET)
        .map(|v| v.as_str().to_ascii_lowercase())
}
fn detect_utf16(bytes: &[u8]) -> &'static encoding_rs::Encoding {
    if bytes.starts_with(&[0xfe, 0xff]) {
        return encoding_rs::UTF_16BE;
    }
    if bytes.starts_with(&[0xff, 0xfe]) {
        return encoding_rs::UTF_16LE;
    }
    let mut score = 0;
    for pair in bytes.chunks_exact(2).take(100) {
        score += i32::from(pair[0] == 0) - i32::from(pair[1] == 0);
    }
    if score > 0 {
        encoding_rs::UTF_16BE
    } else {
        encoding_rs::UTF_16LE
    }
}
pub fn decode(bytes: &[u8], charset: &str) -> Result<String, String> {
    let charset = charset.to_ascii_lowercase();
    let encoding = match charset.as_str() {
        "utf16" | "utf-16" => detect_utf16(bytes),
        "latin1" | "iso-8859-1" | "us-ascii" | "ascii" => {
            return Ok(bytes.iter().copied().map(char::from).collect());
        }
        _ => encoding_rs::Encoding::for_label_no_replacement(charset.as_bytes())
            .ok_or_else(|| format!("unsupported charset \"{}\"", charset.to_ascii_uppercase()))?,
    };
    Ok(encoding.decode_with_bom_removal(bytes).0.into_owned())
}

fn poisoned(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(map) => {
            map.contains_key("__proto__")
                || map
                    .get("constructor")
                    .is_some_and(|v| v.get("prototype").is_some())
                || map.values().any(poisoned)
        }
        serde_json::Value::Array(values) => values.iter().any(poisoned),
        _ => false,
    }
}

/// Marks a native JSON syntax error until the adapter's exception boundary.
/// The original request body is intentionally not retained, logged, or echoed.
#[derive(Debug)]
struct JsonSyntaxFailure(String);

impl fmt::Display for JsonSyntaxFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}
impl std::error::Error for JsonSyntaxFailure {}

pub(in crate::adapters) fn map_parser_exception(error: HttpError) -> HttpError {
    if let Some(syntax) = error.typedCause::<JsonSyntaxFailure>() {
        return BadRequestException::withDescriptionOrOptions(
            syntax.0.clone(),
            HttpExceptionOptions {
                cause: Some(Arc::new(JsonSyntaxFailure(syntax.0.clone()))),
                ..Default::default()
            },
        )
        .into();
    }
    // Express maps transport-side 4xx errors to an HttpException before custom
    // filters. Intrinsic exceptions and server errors keep their identity.
    if let HttpError::Http { status, .. } = error.responseError()
        && (400..500).contains(status)
    {
        let message =
            crate::exceptions::base_exception_filter::BaseExceptionFilter::publicHttpErrorMessage(
                &error,
            );
        let mapped: HttpError = HttpException::new(message, *status).into();
        return mapped.withCause(error);
    }
    error
}

fn parser_http_error(status: u16, message: impl Into<String>) -> HttpError {
    HttpError::Http {
        status,
        message: message.into(),
        expose: true,
    }
}

fn json_syntax_error(message: impl Into<String>) -> HttpError {
    let message = message.into();
    HttpError::new(400, message.clone()).withCause(JsonSyntaxFailure(message))
}

/// Normalize deterministic syntax diagnostics to the reference adapter's
/// JavaScript string offsets without echoing fragments of client input.
/// Other syntax errors still get the same typed 400 with a safe message.
fn json_syntax_message(text: &str, error: &serde_json::Error) -> String {
    let display = error.to_string();
    let kind = display.split(" at line ").next().unwrap_or_default();
    let line_offset = text
        .match_indices('\n')
        .map(|(i, _)| i + 1)
        .nth(error.line().saturating_sub(2))
        .filter(|_| error.line() > 1)
        .unwrap_or(0);
    let mut offset = if error.is_eof() {
        text.len()
    } else {
        (line_offset + error.column().saturating_sub(1)).min(text.len())
    };
    while !text.is_char_boundary(offset) {
        offset -= 1;
    }
    let before = &text[..offset];
    let prev = before
        .trim_end_matches([' ', '\t', '\r', '\n'])
        .chars()
        .next_back();
    let diag = match kind {
        "key must be a string" if prev == Some(',') => {
            "Expected double-quoted property name in JSON"
        }
        "key must be a string" => "Expected property name or '}' in JSON",
        "EOF while parsing an object" if prev == Some('{') => {
            "Expected property name or '}' in JSON"
        }
        "EOF while parsing a string" => "Unterminated string in JSON",
        "expected `:`" => "Expected ':' after property name in JSON",
        "expected `,` or `}`" => "Expected ',' or '}' after property value in JSON",
        "expected `,` or `]`" => "Expected ',' or ']' after array element in JSON",
        "trailing comma" if text.as_bytes().get(offset) == Some(&b'}') => {
            "Expected double-quoted property name in JSON"
        }
        "trailing characters" => "Unexpected non-whitespace character after JSON",
        _ if error.is_eof() => return "Unexpected end of JSON input".into(),
        _ => return "Invalid JSON body".into(),
    };
    // JavaScript counts UTF-16 code units, not UTF-8 bytes. CRLF is one line
    // break; V8 also counts a standalone CR as a break.
    let mut line = 1usize;
    let mut column = 1usize;
    let mut was_cr = false;
    for ch in before.chars() {
        match ch {
            '\r' => {
                line += 1;
                column = 1;
            }
            '\n' => {
                if !was_cr {
                    line += 1;
                }
                column = 1;
            }
            _ => column += ch.len_utf16(),
        }
        was_cr = ch == '\r';
    }
    format!(
        "{diag} at position {} (line {line} column {column})",
        before.encode_utf16().count()
    )
}

pub(super) fn parse_body(
    raw: &[u8],
    content_type: &str,
    header: Option<&str>,
) -> Result<HttpValue, HttpError> {
    let charset = header
        .and_then(getCharset)
        .unwrap_or_else(|| "utf-8".into());
    let unsupported = || {
        parser_http_error(
            415,
            format!("unsupported charset \"{}\"", charset.to_ascii_uppercase()),
        )
    };
    if content_type == "application/json" || content_type.ends_with("+json") {
        if !charset.starts_with("utf-") {
            return Err(unsupported());
        }
        let text = decode(raw, &charset).map_err(|_| unsupported())?;
        if text.is_empty() {
            return Ok(HttpValue::Object(Default::default()));
        }
        let value: serde_json::Value = serde_json::from_str(&text)
            .map_err(|error| json_syntax_error(json_syntax_message(&text, &error)))?;
        if !(value.is_array() || value.is_object()) {
            return Err(json_syntax_error("Invalid JSON body"));
        }
        if poisoned(&value) {
            return Err(HttpError::new(400, "Invalid JSON body"));
        }
        from_json(value).map_err(|_| HttpError::new(400, "Invalid JSON body"))
    } else if content_type == "application/x-www-form-urlencoded" {
        if raw.iter().filter(|b| **b == b'&').count() >= 1000 {
            return Err(parser_http_error(413, "Too many parameters"));
        }
        match charset.as_str() {
            "utf-8" => Ok(HttpValue::Object(parse_form(raw))),
            "iso-8859-1" => {
                // Convert literal and escaped bytes before form decoding, preserving delimiters.
                let mut utf8 = Vec::with_capacity(raw.len());
                let mut i = 0;
                while i < raw.len() {
                    let mut byte = raw[i];
                    if byte == b'%'
                        && i + 2 < raw.len()
                        && raw[i + 1..i + 3].iter().all(u8::is_ascii_hexdigit)
                    {
                        let decoded = u8::from_str_radix(
                            std::str::from_utf8(&raw[i + 1..i + 3]).unwrap(),
                            16,
                        )
                        .unwrap();
                        if decoded >= 128 {
                            byte = decoded;
                            i += 2
                        }
                    }
                    utf8.extend_from_slice(char::from(byte).encode_utf8(&mut [0; 4]).as_bytes());
                    i += 1;
                }
                Ok(HttpValue::Object(parse_form(&utf8)))
            }
            _ => Err(unsupported()),
        }
    } else if content_type.starts_with("text/") {
        decode(raw, &charset)
            .map(HttpValue::String)
            .map_err(|_| unsupported())
    } else if raw.is_empty() {
        Ok(HttpValue::Null)
    } else {
        Ok(HttpValue::Bytes(raw.to_vec()))
    }
}
