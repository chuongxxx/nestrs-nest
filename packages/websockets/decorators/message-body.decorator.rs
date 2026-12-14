use serde_json::{Value, json};
pub fn MessageBody(payload: &Value, key: &str) -> Value {
    if key.is_empty() {
        return payload.clone();
    }
    match payload {
        Value::Object(map) => map.get(key).cloned().unwrap_or_default(),
        Value::Array(values) if key == "length" => json!(values.len()),
        Value::String(value) if key == "length" => json!(value.encode_utf16().count()),
        Value::Array(values) => key
            .parse::<usize>()
            .ok()
            .filter(|n| n.to_string() == key)
            .and_then(|n| values.get(n).cloned())
            .unwrap_or_default(),
        Value::String(value) => key
            .parse::<usize>()
            .ok()
            .filter(|n| n.to_string() == key)
            .and_then(|n| value.encode_utf16().nth(n))
            .map(|v| Value::String(String::from_utf16_lossy(&[v])))
            .unwrap_or_default(),
        _ => Value::Null,
    }
}
