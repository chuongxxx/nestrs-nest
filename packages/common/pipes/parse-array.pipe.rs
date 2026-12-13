use super::{
    PipeOptions, StandardSchema,
    native_pipe::{NativePipe, TransformFuture, asHttpValue, native_pipe},
    parse_float_pipe::parseFinite,
};
use crate::{
    HttpError, HttpValue, Instance, contracts::json_value::from_json,
    contracts::pipe::PipeArgumentMetadata,
};
use crate::{HttpStatus, httpErrorByCode};
use std::sync::Arc;

const EXPECTED: &str = "Validation failed (parsable array expected)";
#[derive(Clone, Default)]
pub enum ArrayItemType {
    #[default]
    Any,
    String,
    Number,
    Boolean,
    Schema(StandardSchema),
    Dto(ArrayValidator),
}

#[derive(Clone)]
pub struct ArrayValidator {
    pipe: Arc<super::ValidationPipe>,
    ty: std::any::TypeId,
    serialize: fn(&Instance) -> Result<HttpValue, HttpError>,
}
impl ArrayItemType {
    /// Validate each item using the same registered packages as an individual DTO.
    pub fn dto<T: serde::Serialize + Send + Sync + 'static>(pipe: super::ValidationPipe) -> Self {
        Self::Dto(ArrayValidator {
            pipe: Arc::new(pipe),
            ty: std::any::TypeId::of::<T>(),
            serialize: |result| {
                if let Some(dto) = result.downcast_ref::<T>() {
                    let json =
                        serde_json::to_value(dto).map_err(|e| HttpError::Unknown(e.to_string()))?;
                    from_json(json).map_err(HttpError::Unknown)
                } else {
                    asHttpValue(result)
                        .ok_or_else(|| HttpError::Unknown("unexpected DTO output".into()))
                }
            },
        })
    }
}
enum ItemFailure {
    Messages(Vec<String>),
    Exception(HttpError),
}
impl From<&str> for ItemFailure {
    fn from(message: &str) -> Self {
        Self::Messages(vec![message.into()])
    }
}
/// Explicit public messages for custom validation exceptions. Other
/// failures (including decoder and transport errors) stay on the error path.
pub struct ArrayValidationMessages(pub Vec<String>);
fn exceptionMessages(error: HttpError) -> Result<Vec<String>, HttpError> {
    if let Some(messages) = error.typedCause::<ArrayValidationMessages>()
        && !messages.0.is_empty()
    {
        return Ok(messages.0.clone());
    }
    if let HttpError::Http {
        message,
        expose: true,
        ..
    } = error.responseError()
    {
        return Ok(vec![message.clone()]);
    }
    let HttpError::Exception {
        response: HttpValue::Object(response),
        ..
    } = error.responseError()
    else {
        return Err(error);
    };
    let Some(message) = response.get("message") else {
        return Err(error);
    };
    let mut output = Vec::new();
    let mut collect = |prefix: &str, value: &HttpValue| {
        let values = match value {
            HttpValue::Array(items) => items.as_slice(),
            other => std::slice::from_ref(other),
        };
        for item in values {
            if let HttpValue::String(text) = item {
                output.push(format!("{prefix}{text}"));
            }
        }
    };
    if let HttpValue::Object(groups) = message {
        for (path, items) in groups {
            let prefix = if path == "..." {
                String::new()
            } else {
                format!("{path}: ")
            };
            collect(&prefix, items);
        }
    } else {
        collect("", message);
    }
    if output.is_empty() {
        return Err(error);
    }
    Ok(output)
}

#[derive(Clone, Default)]
pub struct ParseArrayOptions {
    pub items: ArrayItemType,
    pub separator: Option<String>,
    pub stopAtFirstError: Option<bool>,
    pub maxErrorMessagesLength: Option<usize>,
    pub pipe: PipeOptions,
}
#[derive(Clone, Default)]
pub struct ParseArrayPipe {
    options: ParseArrayOptions,
    exceptionFactory: Option<ArrayExceptionFactory>,
}
type ArrayExceptionFactory = Arc<
    dyn Fn(Vec<String>) -> std::pin::Pin<Box<dyn Future<Output = HttpError> + Send>> + Send + Sync,
>;
impl ParseArrayPipe {
    pub fn new(options: ParseArrayOptions) -> Self {
        Self {
            options,
            exceptionFactory: None,
        }
    }
    pub fn withExceptionFactory<F: Future<Output = HttpError> + Send + 'static>(
        mut self,
        factory: impl Fn(Vec<String>) -> F + Send + Sync + 'static,
    ) -> Self {
        self.exceptionFactory = Some(Arc::new(move |messages| Box::pin(factory(messages))));
        self
    }
    async fn failure(&self, messages: Vec<String>) -> HttpError {
        if let Some(factory) = &self.exceptionFactory {
            return factory(messages).await;
        }
        self.options.pipe.error(messages.join(", "))
    }
    pub async fn transform(&self, value: &HttpValue) -> Result<HttpValue, HttpError> {
        if self.options.pipe.optionalNull(value) {
            return Ok(value.clone());
        }
        let mut values = match value {
            HttpValue::Array(values) => values.clone(),
            HttpValue::String(value) => {
                let separator = self
                    .options
                    .separator
                    .as_deref()
                    .filter(|value| !value.is_empty())
                    .unwrap_or(",");
                value
                    .trim_matches(super::validation_pipe::isJsWhitespace)
                    .split(separator)
                    .map(|item| HttpValue::String(item.to_owned()))
                    .collect()
            }
            _ => return Err(self.failure(vec![EXPECTED.into()]).await),
        };
        let mut errors = Vec::new();
        let mut remaining =
            if self.exceptionFactory.is_some() || self.options.pipe.exceptionFactory.is_some() {
                usize::MAX
            } else {
                super::validation_errors_constants::resolveMaxErrorMessagesLength(
                    self.options.maxErrorMessagesLength,
                )
            };
        for (index, value) in values.iter_mut().enumerate() {
            match self.validateItem(value).await {
                Ok(item) => *value = item,
                Err(error) => {
                    let messages = match error {
                        ItemFailure::Exception(error)
                            if self.options.stopAtFirstError != Some(false) =>
                        {
                            return Err(error);
                        }
                        ItemFailure::Exception(error) => exceptionMessages(error)?,
                        ItemFailure::Messages(messages) => messages,
                    };
                    if self.options.stopAtFirstError != Some(false) {
                        return Err(self
                            .failure(
                                messages
                                    .into_iter()
                                    .map(|s| format!("[{index}] {s}"))
                                    .collect(),
                            )
                            .await);
                    }
                    if remaining == 0 {
                        errors.push(
                            super::validation_errors_constants::OMITTED_ERRORS_MESSAGE.into(),
                        );
                        break;
                    }
                    for message in messages {
                        let message = format!("[{index}] {message}");
                        remaining = remaining.saturating_sub(message.encode_utf16().count());
                        errors.push(message);
                    }
                }
            }
        }
        if errors.is_empty() {
            return Ok(HttpValue::Array(values));
        }
        if let Some(factory) = &self.exceptionFactory {
            return Err(factory(errors).await);
        }
        if let Some(factory) = &self.options.pipe.exceptionFactory {
            Err(factory(errors.join(", ")))
        } else {
            Err(httpErrorByCode(
                self.options
                    .pipe
                    .errorHttpStatusCode
                    .unwrap_or(HttpStatus::BAD_REQUEST),
                errors,
            ))
        }
    }

    async fn validateItem(&self, item: &HttpValue) -> Result<HttpValue, ItemFailure> {
        let parsed = if let HttpValue::String(value) = item {
            if matches!(
                &self.options.items,
                ArrayItemType::String | ArrayItemType::Any
            ) {
                item.clone()
            } else {
                serde_json::from_str(value)
                    .ok()
                    .and_then(|value| from_json(value).ok())
                    .unwrap_or_else(|| item.clone())
            }
        } else {
            item.clone()
        };
        match &self.options.items {
            ArrayItemType::Any => Ok(parsed),
            ArrayItemType::String => Ok(HttpValue::String(
                super::validation_pipe::primitiveString(&parsed),
            )),
            ArrayItemType::Number => {
                let number = if let HttpValue::String(value) = &parsed {
                    let text = value.trim_matches(super::validation_pipe::isJsWhitespace);
                    // Unlike ValidationPipe's unary + conversion, array members
                    // must be decimal. Rust's float parser rejects radix prefixes.
                    text.parse::<f64>().ok().filter(|number| number.is_finite())
                } else if let HttpValue::Number(value) = &parsed {
                    // Number(value) preserves -0. ParseFloatPipe instead converts via String.
                    value.is_finite().then_some(*value)
                } else {
                    parseFinite(&parsed)
                };
                number
                    .map(HttpValue::Number)
                    .ok_or_else(|| "item must be a number".into())
            }
            ArrayItemType::Boolean => match parsed {
                HttpValue::Bool(_) => Ok(parsed),
                _ => Err("item must be a boolean value".into()),
            },
            ArrayItemType::Dto(dto) => {
                let metadata = PipeArgumentMetadata {
                    r#type: "query",
                    metatype: Some(dto.ty),
                    data: None,
                    schema: None,
                };
                let result = dto
                    .pipe
                    .transformAsync(Arc::new(parsed), &metadata)
                    .await
                    .map_err(ItemFailure::Exception)?;
                (dto.serialize)(&result).map_err(ItemFailure::Exception)
            }
            ArrayItemType::Schema(schema) => {
                let value = schema
                    .validate(Arc::new(parsed), None)
                    .await
                    .map_err(|issues| {
                        ItemFailure::Messages(if issues.is_empty() {
                            vec!["invalid array item".into()]
                        } else {
                            issues
                                .into_iter()
                                .map(|issue| issue.formatMessage())
                                .collect()
                        })
                    })?;
                asHttpValue(&value)
                    .ok_or_else(|| "schema returned an unsupported array item".into())
            }
        }
    }
}
impl NativePipe for ParseArrayPipe {
    fn run(self: Arc<Self>, value: Instance, _: PipeArgumentMetadata) -> TransformFuture {
        Box::pin(async move {
            let value = asHttpValue(&value).ok_or_else(|| self.options.pipe.error(EXPECTED))?;
            Ok(Arc::new(self.transform(&value).await?) as Instance)
        })
    }
}
native_pipe!(ParseArrayPipe);
