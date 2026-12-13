use super::{
    ExceptionFactory,
    native_pipe::{NativePipe, TransformFuture, native_pipe},
    validation_errors_constants::limitMessages,
};
use crate::{HttpError, HttpValue, Instance, contracts::pipe::PipeArgumentMetadata};
use crate::{
    HttpStatus,
    utils::{
        httpErrorByCode,
        strip_proto_keys::{stripHttpProtoKeys, stripProtoKeys},
    },
};
use std::{future::Future, pin::Pin, sync::Arc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandardSchemaIssue {
    pub path: Vec<String>,
    pub message: String,
}
impl StandardSchemaIssue {
    pub fn formatMessage(&self) -> String {
        if self.path.is_empty() {
            self.message.clone()
        } else {
            format!("{}: {}", self.path.join("."), self.message)
        }
    }
}
pub type StandardSchemaResult = Result<Instance, Vec<StandardSchemaIssue>>;
type SchemaFuture = Pin<Box<dyn Future<Output = StandardSchemaResult> + Send>>;
type SchemaValidate = dyn Fn(Instance, Option<HttpValue>) -> SchemaFuture + Send + Sync;

#[derive(Clone)]
pub struct StandardSchema(Arc<SchemaValidate>);
impl StandardSchema {
    pub fn new<F, Fut>(validate: F) -> Self
    where
        F: Fn(Instance, Option<HttpValue>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = StandardSchemaResult> + Send + 'static,
    {
        Self(Arc::new(move |value, options| {
            Box::pin(validate(value, options))
        }))
    }
    pub async fn validate(
        &self,
        value: Instance,
        options: Option<HttpValue>,
    ) -> StandardSchemaResult {
        (self.0)(value, options).await
    }
    pub fn metadata(self) -> Instance {
        Arc::new(self)
    }
}

#[derive(Clone)]
pub struct StandardSchemaValidationPipeOptions {
    pub transform: bool,
    pub validateCustomDecorators: bool,
    pub validateOptions: Option<HttpValue>,
    pub errorHttpStatusCode: HttpStatus,
    pub exceptionFactory: Option<ExceptionFactory<Vec<StandardSchemaIssue>>>,
    pub maxErrorMessagesLength: Option<usize>,
}
impl Default for StandardSchemaValidationPipeOptions {
    fn default() -> Self {
        Self {
            transform: true,
            validateCustomDecorators: false,
            validateOptions: None,
            errorHttpStatusCode: HttpStatus::BAD_REQUEST,
            exceptionFactory: None,
            maxErrorMessagesLength: None,
        }
    }
}
#[derive(Clone, Default)]
pub struct StandardSchemaValidationPipe {
    options: StandardSchemaValidationPipeOptions,
}
impl StandardSchemaValidationPipe {
    pub fn new(options: StandardSchemaValidationPipeOptions) -> Self {
        Self { options }
    }
    pub async fn transform(
        &self,
        value: Instance,
        metadata: &PipeArgumentMetadata,
    ) -> Result<Instance, HttpError> {
        let Some(schema) = metadata
            .schema
            .as_ref()
            .and_then(|schema| schema.downcast_ref::<StandardSchema>())
        else {
            return Ok(value);
        };
        if metadata.r#type == "custom" && !self.options.validateCustomDecorators {
            return Ok(value);
        }
        let value = sanitized(value);
        match schema
            .validate(value.clone(), self.options.validateOptions.clone())
            .await
        {
            Ok(output) if self.options.transform => Ok(output),
            Ok(_) => Ok(value),
            Err(issues) => Err(match &self.options.exceptionFactory {
                Some(factory) => factory(issues),
                None => httpErrorByCode(
                    self.options.errorHttpStatusCode,
                    limitMessages(
                        issues.iter().map(StandardSchemaIssue::formatMessage),
                        self.options.maxErrorMessagesLength,
                    ),
                ),
            }),
        }
    }
}
impl NativePipe for StandardSchemaValidationPipe {
    fn run(self: Arc<Self>, value: Instance, metadata: PipeArgumentMetadata) -> TransformFuture {
        Box::pin(async move { self.transform(value, &metadata).await })
    }
}
native_pipe!(StandardSchemaValidationPipe);

fn sanitized(value: Instance) -> Instance {
    if let Some(form) = value.downcast_ref::<crate::utils::close_array_gaps::FormValue>() {
        let mut input = form.toHttpValue();
        stripHttpProtoKeys(&mut input);
        return Arc::new(input);
    }
    if let Some(mut json) = value.downcast_ref::<serde_json::Value>().cloned() {
        stripProtoKeys(&mut json);
        Arc::new(json)
    } else if let Some(input @ (HttpValue::Object(_) | HttpValue::Array(_))) =
        value.downcast_ref::<HttpValue>()
    {
        let mut input = input.clone();
        stripHttpProtoKeys(&mut input);
        Arc::new(input)
    } else {
        value
    }
}
