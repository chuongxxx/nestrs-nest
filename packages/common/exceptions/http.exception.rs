use crate::{HttpError, HttpValue, IntoNativeResponse, RouteFailure};
use std::{collections::BTreeMap, error::Error, fmt, sync::Arc};

#[derive(Clone, Debug, Default)]
pub struct HttpExceptionOptions {
    pub description: Option<String>,
    pub cause: Option<Arc<dyn Error + Send + Sync>>,
    pub errorCode: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct DescriptionAndOptions {
    pub description: Option<String>,
    pub httpExceptionOptions: HttpExceptionOptions,
}
impl From<HttpExceptionOptions> for DescriptionAndOptions {
    fn from(httpExceptionOptions: HttpExceptionOptions) -> Self {
        Self { description: httpExceptionOptions.description.clone(), httpExceptionOptions }
    }
}
impl From<String> for DescriptionAndOptions {
    fn from(description: String) -> Self {
        Self { description: Some(description), ..Self::default() }
    }
}
impl From<&str> for DescriptionAndOptions {
    fn from(description: &str) -> Self { description.to_owned().into() }
}

#[derive(Clone, Debug, PartialEq)]
pub struct HttpExceptionResponse(pub HttpValue);
impl From<HttpValue> for HttpExceptionResponse {
    fn from(value: HttpValue) -> Self {
        Self(value)
    }
}
impl From<String> for HttpExceptionResponse {
    fn from(value: String) -> Self {
        Self(HttpValue::String(value))
    }
}
impl From<&str> for HttpExceptionResponse {
    fn from(value: &str) -> Self {
        value.to_owned().into()
    }
}
impl From<Vec<String>> for HttpExceptionResponse {
    fn from(values: Vec<String>) -> Self {
        Self(HttpValue::Array(
            values.into_iter().map(HttpValue::String).collect(),
        ))
    }
}

#[derive(Clone, Debug)]
pub struct HttpException {
    pub name: &'static str,
    response: HttpValue,
    status: u16,
    options: HttpExceptionOptions,
    message: String,
}
impl HttpException {
    pub fn new(response: impl Into<HttpExceptionResponse>, status: impl Into<u16>) -> Self {
        Self::withOptions(response, status, HttpExceptionOptions::default())
    }

    pub fn withOptions(
        response: impl Into<HttpExceptionResponse>,
        status: impl Into<u16>,
        options: HttpExceptionOptions,
    ) -> Self {
        Self::from_response("HttpException", response.into().0, status.into(), options)
    }

    fn from_response(name: &'static str, response: HttpValue, status: u16, mut options: HttpExceptionOptions) -> Self {
        options.errorCode = options.errorCode.filter(|code| !code.is_empty());
        let fallback = || {
            let bytes = name.as_bytes();
            let mut words = Vec::new();
            let mut i = 0;
            while i < bytes.len() {
                let start = i;
                i += 1;
                if bytes[start].is_ascii_digit() {
                    while i < bytes.len() && bytes[i].is_ascii_digit() { i += 1; }
                } else if bytes[start].is_ascii_uppercase() {
                    while i < bytes.len() && bytes[i].is_ascii_lowercase() { i += 1; }
                    if i == start + 1 { continue; }
                } else { continue; }
                words.push(&name[start..i]);
            }
            if words.is_empty() { "Error".into() } else { words.join(" ") }
        };
        let message = match &response {
            HttpValue::String(message) => message.clone(),
            HttpValue::Object(body) => match body.get("message") {
                Some(HttpValue::String(message)) => message.clone(),
                _ => fallback(),
            },
            _ => fallback(),
        };
        Self {
            response,
            name,
            status,
            options,
            message,
        }
    }

    pub fn getResponse(&self) -> &HttpValue {
        &self.response
    }

    pub fn getStatus(&self) -> u16 {
        self.status
    }

    pub fn getErrorCode(&self) -> Option<&str> {
        self.options.errorCode.as_deref()
    }

    pub fn createBody(
        input: impl Into<HttpExceptionResponse>,
        description: &str,
        statusCode: impl Into<u16>,
        errorCode: Option<&str>,
    ) -> HttpValue {
        let input = input.into().0;
        let status = statusCode.into();
        let missing = match &input {
            HttpValue::Null | HttpValue::Bool(false) => true,
            HttpValue::String(message) => message.is_empty(),
            HttpValue::Number(number) => *number == 0.0 || number.is_nan(),
            HttpValue::Integer(number) => *number == 0,
            HttpValue::Unsigned(number) => *number == 0,
            _ => false,
        };
        let mut body = BTreeMap::from([("statusCode".into(), HttpValue::Unsigned(status.into()))]);
        if missing {
            body.insert("message".into(), HttpValue::String(description.into()));
        } else if matches!(
            input,
            HttpValue::String(_)
                | HttpValue::Array(_)
                | HttpValue::Number(_)
                | HttpValue::Integer(_)
                | HttpValue::Unsigned(_)
        ) {
            body.insert("message".into(), input);
            body.insert("error".into(), HttpValue::String(description.into()));
        } else {
            return input;
        }
        if let Some(code) = errorCode.filter(|code| !code.is_empty()) {
            body.insert("errorCode".into(), HttpValue::String(code.into()));
        }
        HttpValue::Object(body)
    }

    pub fn getDescriptionFrom(input: impl Into<DescriptionAndOptions>) -> Option<String> {
        input.into().description
    }

    pub fn getHttpExceptionOptionsFrom(input: impl Into<DescriptionAndOptions>) -> HttpExceptionOptions {
        input.into().httpExceptionOptions
    }

    pub fn extractDescriptionAndOptionsFrom(input: impl Into<DescriptionAndOptions>) -> DescriptionAndOptions {
        input.into()
    }

    pub(crate) fn named(
        name: &'static str,
        description: &str,
        status: u16,
        input: impl Into<HttpExceptionResponse>,
        options: HttpExceptionOptions,
    ) -> Self {
        Self::from_response(
            name,
            Self::createBody(input, description, status, options.errorCode.as_deref()),
            status,
            options,
        )
    }

    pub(crate) fn toHttpError(&self) -> HttpError {
        HttpError::Exception {
            status: self.status,
            response: self.response.clone(),
            errorCode: self.options.errorCode.clone(),
        }
    }
}
impl fmt::Display for HttpException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}
impl Error for HttpException {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.options
            .cause
            .as_deref()
            .map(|cause| cause as &dyn Error)
    }
}
impl From<HttpException> for HttpError {
    fn from(exception: HttpException) -> Self {
        exception.toHttpError().withCause(exception)
    }
}
impl IntoNativeResponse for HttpException {
    fn into_native_response(self) -> Result<crate::Instance, String> {
        RouteFailure(self.into()).into_native_response()
    }
}

macro_rules! http_exception {
    ($exception:ident, $status:ident, $description:literal) => {
        #[derive(Clone, Debug)]
        pub struct $exception(super::HttpException);
        impl $exception {
            pub fn new(input: impl Into<super::HttpExceptionResponse>) -> Self {
                Self::withOptions(input, $description, super::HttpExceptionOptions::default())
            }
            pub fn withDescriptionOrOptions(
                input: impl Into<super::HttpExceptionResponse>,
                options: impl Into<super::DescriptionAndOptions>,
            ) -> Self {
                let parsed = super::HttpException::extractDescriptionAndOptionsFrom(options);
                Self::withOptions(input, parsed.description.as_deref().unwrap_or($description), parsed.httpExceptionOptions)
            }
            pub fn withOptions(
                input: impl Into<super::HttpExceptionResponse>,
                description: &str,
                options: super::HttpExceptionOptions,
            ) -> Self {
                Self(super::HttpException::named(
                    stringify!($exception),
                    description,
                    crate::HttpStatus::$status.into(),
                    input,
                    options,
                ))
            }
        }
        impl Default for $exception {
            fn default() -> Self {
                Self::new(crate::HttpValue::Null)
            }
        }
        impl std::ops::Deref for $exception {
            type Target = super::HttpException;
            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }
        impl std::fmt::Display for $exception {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                std::fmt::Display::fmt(&self.0, formatter)
            }
        }
        impl std::error::Error for $exception {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                std::error::Error::source(&self.0)
            }
        }
        impl From<$exception> for crate::HttpError {
            fn from(exception: $exception) -> Self {
                exception
                    .0
                    .clone()
                    .toHttpError()
                    .withCause(exception.0.clone())
                    .withCause(exception)
            }
        }
        impl crate::IntoNativeResponse for $exception {
            fn into_native_response(self) -> Result<crate::Instance, String> {
                crate::RouteFailure(self.into()).into_native_response()
            }
        }
    };
}
pub(super) use http_exception;
