use crate::helpers::http_adapter_host::HttpAdapterHost;
use crate::{
    adapters::{AbstractHttpAdapter, HttpValue, ResponseRef},
    errors::exception_handler::LogSink,
};
pub use nest_common::contracts::http_error::{HttpError, TypedHttpError};
use std::{collections::BTreeMap, sync::Arc};
enum AdapterSource {
    Direct(Arc<dyn AbstractHttpAdapter>),
    Host(Arc<HttpAdapterHost>),
}
pub struct BaseExceptionFilter {
    source: AdapterSource,
    logger: Option<LogSink>,
}
impl BaseExceptionFilter {
    pub fn new(applicationRef: Arc<dyn AbstractHttpAdapter>) -> Self {
        Self {
            source: AdapterSource::Direct(applicationRef),
            logger: None,
        }
    }
    /// Resolve the application's current adapter at catch time, including
    /// filters created before the HTTP platform has initialized.
    pub fn fromHost(host: Arc<HttpAdapterHost>) -> Self {
        Self {
            source: AdapterSource::Host(host),
            logger: None,
        }
    }
    pub(crate) fn adapter(&self) -> Result<Arc<dyn AbstractHttpAdapter>, String> {
        match &self.source {
            AdapterSource::Direct(adapter) => Ok(adapter.clone()),
            AdapterSource::Host(host) => host
                .httpAdapter()
                .ok_or_else(|| "HTTP adapter has not been initialized".to_owned())?
                .downcast_ref::<Arc<dyn AbstractHttpAdapter>>()
                .cloned()
                .ok_or_else(|| "HTTP adapter host has an incompatible adapter".to_owned()),
        }
    }
    pub fn withLogger(mut self, logger: LogSink) -> Self {
        self.logger = Some(logger);
        self
    }
    pub fn catch(&self, exception: &HttpError, response: &ResponseRef) -> Result<(), String> {
        match exception.responseError() {
            HttpError::Exception {
                status,
                response: body,
                errorCode,
            } if (100..600).contains(status) => {
                let adapter = self.adapter()?;
                if adapter.isHeadersSent(response) {
                    return adapter.end(response);
                }
                let body = match body {
                    HttpValue::Object(_) | HttpValue::Array(_) => body.clone(),
                    _ => {
                        let mut m = BTreeMap::from([
                            ("statusCode".into(), HttpValue::Number(*status as f64)),
                            ("message".into(), body.clone()),
                        ]);
                        if let Some(code) = errorCode {
                            m.insert("errorCode".into(), HttpValue::String(code.clone()));
                        }
                        HttpValue::Object(m)
                    }
                };
                adapter.reply(response, Some(Arc::new(body)), Some(*status))
            }
            _ => self.handleUnknownError(exception, response),
        }
    }
    pub fn handleUnknownError(
        &self,
        error: &HttpError,
        response: &ResponseRef,
    ) -> Result<(), String> {
        let adapter = self.adapter()?;
        if adapter.isHeadersSent(response) {
            adapter.end(response)?;
            error.logUnhandled(self.logger.as_ref());
            return Ok(());
        }
        let (status, msg) = if self.isHttpError(error) {
            (error.status(), self.getHttpErrorMessage(error))
        } else {
            (500, "Internal server error".into())
        };
        adapter.reply(
            response,
            Some(Arc::new(HttpValue::Object(BTreeMap::from([
                ("statusCode".into(), HttpValue::Number(status as f64)),
                ("message".into(), HttpValue::String(msg)),
            ])))),
            Some(status),
        )?;
        error.logUnhandled(self.logger.as_ref());
        Ok(())
    }
    /// Convert an adapter's plain error object at the transport boundary.
    /// Never expose the raw object or coerce strings into HTTP status codes.
    pub fn catchObject(&self, error: &serde_json::Value, response: &ResponseRef) -> Result<(), String> {
        let status = error.get("statusCode").and_then(|v| v.as_f64())
            .filter(|n| n.fract() == 0.0 && (400.0..600.0).contains(n));
        let message = error.get("message").and_then(|v| v.as_str());
        let validation = error.get("code").and_then(|v| v.as_str()) == Some("FST_ERR_VALIDATION");
        let exception = match (status, message) {
            (Some(status), Some(message)) if validation || !message.is_empty() => HttpError::Http {
                status: status as u16,
                message: message.into(),
                expose: error.get("expose").and_then(|v| v.as_bool()).unwrap_or(true),
            },
            _ => HttpError::Unknown("unrecognized HTTP error".into()),
        };
        self.catch(&exception, response)
    }
    pub fn isExceptionObject(&self, error: &HttpError) -> bool {
        match error.responseError() {
            HttpError::Unknown(s) | HttpError::Http { message: s, .. } => !s.is_empty(),
            HttpError::Exception { .. } => true,
            HttpError::Typed(_) => unreachable!("responseError unwraps typed errors"),
        }
    }
    pub fn isHttpError(&self, error: &HttpError) -> bool {
        matches!(error.responseError(),HttpError::Http{status,..} if (400..600).contains(status))
    }
    pub fn getHttpErrorMessage(&self, error: &HttpError) -> String {
        Self::publicHttpErrorMessage(error)
    }
    pub(crate) fn publicHttpErrorMessage(error: &HttpError) -> String {
        if let HttpError::Http {
            status,
            message,
            expose,
        } = error.responseError()
        {
            if *expose {
                return message.clone();
            }
            return match status {
                400 => "Bad Request",
                401 => "Unauthorized",
                403 => "Forbidden",
                404 => "Not Found",
                405 => "Method Not Allowed",
                406 => "Not Acceptable",
                408 => "Request Timeout",
                409 => "Conflict",
                410 => "Gone",
                412 => "Precondition Failed",
                413 => "Payload Too Large",
                415 => "Unsupported Media Type",
                418 => "I'm a Teapot",
                425 => "Too Early",
                509 => "Bandwidth Limit Exceeded",
                422 => "Unprocessable Entity",
                429 => "Too Many Requests",
                500 => "Internal Server Error",
                502 => "Bad Gateway",
                503 => "Service Unavailable",
                504 => "Gateway Timeout",
                other => {
                    return hyper::StatusCode::from_u16(*other)
                        .ok()
                        .and_then(|status| status.canonical_reason())
                        .unwrap_or("Internal server error")
                        .to_owned();
                }
            }
            .into();
        }
        "Internal server error".into()
    }
}
