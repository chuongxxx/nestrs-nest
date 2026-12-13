use crate::{
    HttpError, HttpValue, Instance, RouteFailure,
    contracts::pipe::{PipeArgumentMetadata, PipeFuture},
};
use crate::{HttpStatus, utils::http_error_by_code::httpErrorByCode};
use std::{future::Future, pin::Pin, sync::Arc};

pub type ExceptionFactory<T = String> = Arc<dyn Fn(T) -> HttpError + Send + Sync>;

#[derive(Clone, Default)]
pub struct PipeOptions {
    pub errorHttpStatusCode: Option<HttpStatus>,
    pub exceptionFactory: Option<ExceptionFactory>,
    pub optional: bool,
}
impl PipeOptions {
    pub(crate) fn error(&self, message: impl Into<String>) -> HttpError {
        let message = message.into();
        match &self.exceptionFactory {
            Some(factory) => factory(message),
            None => httpErrorByCode(
                self.errorHttpStatusCode.unwrap_or(HttpStatus::BAD_REQUEST),
                message,
            ),
        }
    }

    pub(crate) fn optionalNull(&self, value: &HttpValue) -> bool {
        self.optional && matches!(value, HttpValue::Null)
    }
}

pub(super) type TransformFuture = Pin<Box<dyn Future<Output = Result<Instance, HttpError>> + Send>>;
pub(super) trait NativePipe: Send + Sync + 'static {
    fn describe(&self, _callback: &crate::contracts::pipe::PipeTransform) {}
    fn run(self: Arc<Self>, value: Instance, metadata: PipeArgumentMetadata) -> TransformFuture;
}
pub(super) fn invoke<P: NativePipe>(
    pipe: Arc<P>,
    value: Instance,
    metadata: PipeArgumentMetadata,
) -> PipeFuture {
    Box::pin(async move {
        match pipe.run(value, metadata).await {
            Ok(value) => Ok(value),
            Err(error) => Ok(Arc::new(RouteFailure(error)) as Instance),
        }
    })
}

pub(crate) fn asHttpValue(value: &Instance) -> Option<HttpValue> {
    if let Some(form) = value.downcast_ref::<crate::utils::close_array_gaps::FormValue>() {
        return Some(form.toHttpValue());
    }
    if let Some(value) = value.downcast_ref::<HttpValue>() {
        return Some(value.clone());
    }
    if value.is::<()>() {
        return Some(HttpValue::Null);
    }
    if let Some(value) = value.downcast_ref::<serde_json::Value>() {
        return crate::contracts::json_value::from_json(value.clone()).ok();
    }
    if let Some(value) = value.downcast_ref::<String>() {
        return Some(HttpValue::String(value.clone()));
    }
    if let Some(value) = value.downcast_ref::<bool>() {
        return Some(HttpValue::Bool(*value));
    }
    macro_rules! number {
        ($kind:ty, $convert:expr) => {
            if let Some(value) = value.downcast_ref::<$kind>() {
                return Some($convert(*value));
            }
        };
    }
    number!(f32, |value| HttpValue::Number(f64::from(value)));
    number!(f64, HttpValue::Number);
    number!(i32, |value| HttpValue::from_i64(i64::from(value)));
    number!(i64, HttpValue::from_i64);
    number!(u32, |value| HttpValue::from_u64(u64::from(value)));
    number!(u64, HttpValue::from_u64);
    None
}

macro_rules! native_pipe {
    ($pipe:ty) => {
        impl $pipe {
            pub fn pipe(self) -> crate::contracts::pipe::PipeTransform {
                let pipe = std::sync::Arc::new(self);
                let bound = pipe.clone();
                let callback: crate::contracts::pipe::PipeTransform =
                    std::sync::Arc::new(move |value, metadata| {
                        $crate::pipes::native_pipe::invoke(bound.clone(), value, metadata)
                    });
                $crate::pipes::native_pipe::NativePipe::describe(pipe.as_ref(), &callback);
                callback
            }
        }
        impl crate::contracts::enhancers::PipeTransformClass for $pipe {
            fn transform(
                self: std::sync::Arc<Self>,
                value: crate::Instance,
                metadata: crate::contracts::pipe::PipeArgumentMetadata,
            ) -> crate::contracts::pipe::PipeFuture {
                $crate::pipes::native_pipe::invoke(self, value, metadata)
            }
        }
    };
}

macro_rules! http_value_pipe {
    ($pipe:ty, $message:expr) => {
        impl super::native_pipe::NativePipe for $pipe {
            fn run(
                self: std::sync::Arc<Self>,
                value: crate::Instance,
                _: crate::contracts::pipe::PipeArgumentMetadata,
            ) -> super::native_pipe::TransformFuture {
                Box::pin(async move {
                    let input = super::native_pipe::asHttpValue(&value)
                        .ok_or_else(|| self.options.error($message))?;
                    Ok(std::sync::Arc::new(self.transform(&input)?) as _)
                })
            }
        }
        super::native_pipe::native_pipe!($pipe);
    };
}
pub(super) use {http_value_pipe, native_pipe};
