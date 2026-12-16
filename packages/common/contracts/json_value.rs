//! Native Serde bridge; no JavaScript reflection or JSON parser reimplementation.
use super::http::HttpValue;
use serde_json::{Number, Value};

pub fn from_json(value: Value) -> Result<HttpValue, String> {
    Ok(match value {
        Value::Null => HttpValue::Null,
        Value::Bool(value) => HttpValue::Bool(value),
        Value::Number(value) => {
            if let Some(v) = value.as_i64() {
                HttpValue::from_i64(v)
            } else if let Some(v) = value.as_u64() {
                HttpValue::from_u64(v)
            } else {
                HttpValue::Number(value.as_f64().ok_or("JSON number is out of range")?)
            }
        }
        Value::String(value) => HttpValue::String(value),
        Value::Array(values) => HttpValue::Array(
            values
                .into_iter()
                .map(from_json)
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(values) => HttpValue::Object(
            values
                .into_iter()
                .map(|(key, value)| Ok((key, from_json(value)?)))
                .collect::<Result<_, String>>()?,
        ),
    })
}
pub fn to_json(value: &HttpValue) -> Result<Value, String> {
    Ok(match value {
        HttpValue::Null => Value::Null,
        HttpValue::Bool(value) => Value::Bool(*value),
        HttpValue::Number(value)
            if value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_991.0 =>
        {
            Value::Number(Number::from(*value as i64))
        }
        HttpValue::Number(value) => Number::from_f64(*value).map_or(Value::Null, Value::Number),
        HttpValue::Integer(value) => Value::Number(Number::from(*value)),
        HttpValue::Unsigned(value) => Value::Number(Number::from(*value)),
        HttpValue::String(value) => Value::String(value.clone()),
        HttpValue::Bytes(value) => Value::Array(
            value
                .iter()
                .map(|v| Value::Number(Number::from(*v)))
                .collect(),
        ),
        HttpValue::Array(values) => {
            Value::Array(values.iter().map(to_json).collect::<Result<_, _>>()?)
        }
        HttpValue::Object(values) => Value::Object(
            values
                .iter()
                .map(|(key, value)| Ok((key.clone(), to_json(value)?)))
                .collect::<Result<_, String>>()?,
        ),
    })
}
/// Explicit Serde response wrapper; avoids blanket impl conflicts and permits
/// application DTOs without changing existing primitive/HttpValue semantics.
pub struct Json<T>(pub T);
impl<T: serde::Serialize> super::native_response::IntoNativeResponse for Json<T> {
    fn into_native_response(self) -> Result<super::instance::Instance, String> {
        let value = serde_json::to_value(self.0).map_err(|e| e.to_string())?;
        Ok(std::sync::Arc::new(value))
    }
}
impl super::native_response::IntoNativeResponse for Value {
    fn into_native_response(self) -> Result<super::instance::Instance, String> {
        Ok(std::sync::Arc::new(self))
    }
}

use super::instance::Instance;
use serde::de::DeserializeOwned;
use std::sync::Arc;
pub fn decodeJson<T: DeserializeOwned + Send + Sync + 'static>(
    value: Instance,
) -> Result<Instance, String> {
    // A typed validation pipe may already have transformed this parameter.
    if value.is::<T>() {
        return Ok(value);
    }
    let json = if let Some(json) = value.downcast_ref::<Value>() {
        json.clone()
    } else if let Some(value) = value.downcast_ref::<HttpValue>() {
        to_json(value)?
    } else {
        return Err("JSON decoder expected HttpValue or serde_json::Value".into());
    };
    let value =
        serde_json::from_value::<T>(json).map_err(|_| "Invalid JSON parameter".to_owned())?;
    Ok(Arc::new(value))
}
pub fn decodeJsonWrapper<T: DeserializeOwned + Send + Sync + 'static>(
    value: Instance,
) -> Result<Instance, String> {
    let value = decodeJson::<T>(value)?
        .downcast::<T>()
        .map_err(|_| "JSON decoder type mismatch")?;
    let value = Arc::try_unwrap(value).map_err(|_| "JSON decoder returned shared value")?;
    Ok(Arc::new(Json(value)))
}
/// Generated code moves an owned decoded DTO out of its dedicated slot instead
/// of imposing Clone on all application request types.
pub fn takeDecoded<T: Send + Sync + 'static>(
    args: &mut [Instance],
    index: usize,
) -> Result<T, String> {
    let slot = args
        .get_mut(index)
        .ok_or("decoded argument index missing")?;
    let value = std::mem::replace(slot, Arc::new(()))
        .downcast::<T>()
        .map_err(|_| "decoded argument type mismatch")?;
    Arc::try_unwrap(value).map_err(|_| "decoded argument was unexpectedly shared".into())
}

fn isNullJsonArgument(value: &Instance) -> bool {
    matches!(value.downcast_ref::<HttpValue>(), Some(HttpValue::Null))
        || matches!(value.downcast_ref::<Value>(), Some(Value::Null))
}
pub fn decodeOptionalJson<T: DeserializeOwned + Send + Sync + 'static>(
    value: Instance,
) -> Result<Instance, String> {
    if isNullJsonArgument(&value) {
        Ok(Arc::new(HttpValue::Null))
    } else {
        decodeJson::<T>(value)
    }
}
pub fn decodeOptionalJsonWrapper<T: DeserializeOwned + Send + Sync + 'static>(
    value: Instance,
) -> Result<Instance, String> {
    if isNullJsonArgument(&value) {
        Ok(Arc::new(HttpValue::Null))
    } else {
        decodeJsonWrapper::<T>(value)
    }
}
pub fn takeOptionalDecoded<T: Send + Sync + 'static>(
    args: &mut [Instance],
    index: usize,
) -> Result<Option<T>, String> {
    if isNullJsonArgument(args.get(index).ok_or("decoded argument index missing")?) {
        Ok(None)
    } else {
        takeDecoded::<T>(args, index).map(Some)
    }
}

/// Internal dispatch used by generated controller bindings. The more specific
/// reference implementation is selected when the concrete parameter implements
/// Serde; a native value supplied by the transport or a pipe always wins.
#[doc(hidden)]
pub struct AutoRouteArgument<T>(pub std::marker::PhantomData<fn() -> T>);

#[doc(hidden)]
pub trait AutoRouteDecode {
    fn decode(self, value: Instance, optional: bool) -> Result<Instance, String>;
}

impl<T: Send + Sync + 'static> AutoRouteDecode for &AutoRouteArgument<T> {
    fn decode(self, value: Instance, optional: bool) -> Result<Instance, String> {
        if optional && isNullJsonArgument(&value) {
            return Ok(Arc::new(HttpValue::Null));
        }
        super::native_response::validateNativeRouteArgument::<T>(value)
    }
}

impl<T: DeserializeOwned + Send + Sync + 'static> AutoRouteDecode for &&AutoRouteArgument<T> {
    fn decode(self, value: Instance, optional: bool) -> Result<Instance, String> {
        if optional && isNullJsonArgument(&value) {
            return Ok(Arc::new(HttpValue::Null));
        }
        // Preserve native primitives (including range checks and raw bytes)
        // before considering conversion of a structured or scalar JSON value.
        match super::native_response::validateNativeRouteArgument::<T>(value.clone()) {
            Ok(value) => Ok(value),
            Err(error) if native_scalar::<T>() && value.is::<HttpValue>() => Err(error),
            Err(_) => decodeJson::<T>(value),
        }
    }
}

fn native_scalar<T: 'static>() -> bool {
    use std::any::TypeId;
    let id = TypeId::of::<T>();
    [
        TypeId::of::<bool>(),
        TypeId::of::<String>(),
        TypeId::of::<f32>(),
        TypeId::of::<f64>(),
        TypeId::of::<i8>(),
        TypeId::of::<i16>(),
        TypeId::of::<i32>(),
        TypeId::of::<i64>(),
        TypeId::of::<i128>(),
        TypeId::of::<isize>(),
        TypeId::of::<u8>(),
        TypeId::of::<u16>(),
        TypeId::of::<u32>(),
        TypeId::of::<u64>(),
        TypeId::of::<u128>(),
        TypeId::of::<usize>(),
    ]
    .contains(&id)
}

#[doc(hidden)]
pub trait AutoRouteTake<T>: Sized {
    fn take(self, args: &mut [Instance], index: usize) -> Result<T, String>;

    fn take_optional(self, args: &mut [Instance], index: usize) -> Result<Option<T>, String> {
        if isNullJsonArgument(args.get(index).ok_or("route argument index missing")?) {
            Ok(None)
        } else {
            self.take(args, index).map(Some)
        }
    }
}

impl<T: Send + Sync + 'static> AutoRouteTake<T> for &AutoRouteArgument<T> {
    fn take(self, args: &mut [Instance], index: usize) -> Result<T, String> {
        takeDecoded(args, index)
    }
}

impl<T: Clone + Send + Sync + 'static> AutoRouteTake<T> for &&AutoRouteArgument<T> {
    fn take(self, args: &mut [Instance], index: usize) -> Result<T, String> {
        let slot = args.get_mut(index).ok_or("route argument index missing")?;
        let value = std::mem::replace(slot, Arc::new(()))
            .downcast::<T>()
            .map_err(|_| "route argument type mismatch")?;
        Ok(Arc::try_unwrap(value).unwrap_or_else(|shared| (*shared).clone()))
    }
}

#[doc(hidden)]
pub trait AutoRouteValidation {
    fn validation(self, optional: bool) -> Option<crate::pipes::NativeDtoValidation>;
}

impl<T> AutoRouteValidation for &AutoRouteArgument<T> {
    fn validation(self, _: bool) -> Option<crate::pipes::NativeDtoValidation> {
        None
    }
}

impl<T: DeserializeOwned + serde::Serialize + validator::Validate + Send + Sync + 'static>
    AutoRouteValidation for &&AutoRouteArgument<T>
{
    fn validation(self, optional: bool) -> Option<crate::pipes::NativeDtoValidation> {
        Some(crate::pipes::NativeDtoValidation::of::<T>(optional))
    }
}
