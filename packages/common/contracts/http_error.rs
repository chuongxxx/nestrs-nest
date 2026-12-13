use super::http::HttpValue;
use std::{
    any::{Any, TypeId},
    sync::Arc,
};

pub type LogSink = Arc<dyn Fn(&str) + Send + Sync>;
#[derive(Clone, Debug, PartialEq)]
pub enum HttpError {
    Exception {
        status: u16,
        response: HttpValue,
        errorCode: Option<String>,
    },
    Http {
        status: u16,
        message: String,
        expose: bool,
    },
    Unknown(String),
    /// Native exception identity is independent of the HTTP response status.
    Typed(TypedHttpError),
}
#[derive(Clone)]
pub struct TypedHttpError {
    value: Arc<dyn Any + Send + Sync>,
    name: &'static str,
    response: Box<HttpError>,
}
impl std::fmt::Debug for TypedHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedHttpError")
            .field("type", &self.name)
            .field("response", &self.response)
            .finish_non_exhaustive()
    }
}
impl PartialEq for TypedHttpError {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.value, &other.value) && self.response == other.response
    }
}
impl HttpError {
    pub fn new(status: u16, message: impl Into<String>) -> Self {
        Self::Exception {
            status,
            response: HttpValue::String(message.into()),
            errorCode: None,
        }
    }
    /// Attach a typed error to an explicit public response. The payload is
    /// never serialized by the default HTTP exception filter.
    pub fn withCause<T: Any + Send + Sync>(self, cause: T) -> Self {
        Self::Typed(TypedHttpError {
            value: Arc::new(cause),
            name: std::any::type_name::<T>(),
            response: Box::new(self),
        })
    }
    pub fn typedCause<T: Any + Send + Sync>(&self) -> Option<&T> {
        match self {
            Self::Typed(error) => error
                .value
                .downcast_ref::<T>()
                .or_else(|| error.response.typedCause::<T>()),
            _ => None,
        }
    }
    pub fn matchesType(&self, ty: TypeId) -> bool {
        match self {
            Self::Typed(error) => {
                error.value.as_ref().type_id() == ty || error.response.matchesType(ty)
            }
            _ => false,
        }
    }
    pub fn responseError(&self) -> &HttpError {
        let mut error = self;
        while let Self::Typed(typed) = error {
            error = &typed.response;
        }
        error
    }
    pub fn isIntrinsic(&self) -> bool {
        matches!(self.responseError(), Self::Exception { .. })
    }
    /// Server-side reporting only. Never disclose private error payloads to clients.
    pub fn logUnhandled(&self, sink: Option<&LogSink>) {
        if self.isIntrinsic() {
            return;
        }
        let message = format!("[ExceptionsHandler] {self:?}");
        if let Some(sink) = sink {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sink(&message)));
        } else {
            eprintln!("{message}");
        }
    }
    pub fn status(&self) -> u16 {
        let s = match self {
            Self::Exception { status, .. } if (100..600).contains(status) => return *status,
            Self::Exception { .. } => return 500,
            Self::Http { status, .. } => *status,
            Self::Unknown(_) => 500,
            Self::Typed(error) => return error.response.status(),
        };
        if (400..600).contains(&s) { s } else { 500 }
    }
}
