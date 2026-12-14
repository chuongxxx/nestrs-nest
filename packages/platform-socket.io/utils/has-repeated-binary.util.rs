use socketioxide::{adapter::Adapter, handler::FromMessageParts, socket::Socket};
use socketioxide_core::Value;
use std::{collections::HashSet, convert::Infallible, sync::Arc};

pub struct BinaryCheck {
    pub repeated: bool,
}
impl<A: Adapter> FromMessageParts<A> for BinaryCheck {
    type Error = Infallible;
    fn from_message_parts(
        _: &Arc<Socket<A>>,
        raw: &mut Value,
        _: &Option<i64>,
    ) -> Result<Self, Self::Error> {
        let repeated = match raw {
            Value::Str(data, Some(parts)) if !parts.is_empty() => {
                serde_json::from_str::<serde_json::Value>(data.as_str())
                    .is_ok_and(|v| hasRepeatedBinary(&v))
            }
            _ => false,
        };
        Ok(Self { repeated })
    }
}
/// Check the attachment indices before the adapter expands them into JSON
/// arrays. Equal bytes at different indices are distinct attachments.
pub fn hasRepeatedBinary(message: &serde_json::Value) -> bool {
    let mut stack = vec![message];
    let mut indices = HashSet::new();
    while let Some(v) = stack.pop() {
        match v {
            serde_json::Value::Object(obj) => {
                if obj.get("_placeholder").and_then(|v| v.as_bool()) == Some(true)
                    && let Some(id) = obj.get("num").and_then(|v| v.as_u64())
                {
                    if !indices.insert(id) {
                        return true;
                    }
                } else {
                    stack.extend(obj.values());
                }
            }
            serde_json::Value::Array(values) => stack.extend(values),
            _ => {}
        }
    }
    false
}
