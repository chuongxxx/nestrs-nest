use super::{HttpValue, RequestFailure, parse_form};
use crate::helpers::json_value::from_json;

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
pub(super) fn parse_body(
    raw: &[u8],
    content_type: &str,
    header: Option<&str>,
) -> Result<HttpValue, RequestFailure> {
    let charset = header
        .and_then(getCharset)
        .unwrap_or_else(|| "utf-8".into());
    let unsupported = || RequestFailure::new(415, "Unsupported charset");
    if content_type == "application/json" || content_type.ends_with("+json") {
        if !charset.starts_with("utf-") {
            return Err(unsupported());
        }
        let text = decode(raw, &charset).map_err(|_| unsupported())?;
        if text.is_empty() {
            return Ok(HttpValue::Object(Default::default()));
        }
        let invalid = || RequestFailure::new(400, "Invalid JSON body");
        let value: serde_json::Value = serde_json::from_str(&text).map_err(|_| invalid())?;
        if !(value.is_array() || value.is_object()) || poisoned(&value) {
            return Err(invalid());
        }
        from_json(value).map_err(|_| invalid())
    } else if content_type == "application/x-www-form-urlencoded" {
        if raw.iter().filter(|b| **b == b'&').count() >= 1000 {
            return Err(RequestFailure::new(413, "Too many parameters"));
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
