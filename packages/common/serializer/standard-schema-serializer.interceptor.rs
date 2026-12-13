use super::response::{contextMetadata, mapResponse};
use crate::{
    CallHandler, ExecutionContextHost, HttpValue, Instance, InterceptorClass, MetadataReader,
    NestInterceptor, contracts::interceptor::InterceptorFuture, contracts::json_value::from_json,
};
use crate::{StandardSchema, pipes::native_pipe::asHttpValue};
use std::{collections::HashMap, sync::Arc};

#[derive(Clone, Default)]
pub struct StandardSchemaSerializerInterceptorOptions {
    pub schema: Option<StandardSchema>,
    pub validateOptions: Option<HttpValue>,
}
#[derive(Clone)]
pub struct StandardSchemaSerializerInterceptor {
    reflector: Arc<dyn MetadataReader>,
    defaultOptions: StandardSchemaSerializerInterceptorOptions,
    schemas: HashMap<String, StandardSchema>,
}
impl StandardSchemaSerializerInterceptor {
    pub fn new(reflector: Arc<dyn MetadataReader>) -> Self {
        Self::withOptions(
            reflector,
            StandardSchemaSerializerInterceptorOptions::default(),
        )
    }
    pub fn withOptions(
        reflector: Arc<dyn MetadataReader>,
        defaultOptions: StandardSchemaSerializerInterceptorOptions,
    ) -> Self {
        Self {
            reflector,
            defaultOptions,
            schemas: HashMap::new(),
        }
    }
    pub fn withSchema(mut self, name: impl Into<String>, schema: StandardSchema) -> Self {
        self.schemas.insert(name.into(), schema);
        self
    }
    pub fn interceptor(self) -> NestInterceptor {
        let this = Arc::new(self);
        Arc::new(move |context, next| this.clone().intercept(context, next))
    }
    pub fn getContextOptions(
        &self,
        context: &ExecutionContextHost,
    ) -> Result<StandardSchemaSerializerInterceptorOptions, String> {
        let (handler, class) = contextMetadata(self.reflector.as_ref(), context);
        let pick = |key| {
            handler
                .as_ref()
                .and_then(|value| value.get(key))
                .filter(|value| !value.is_null())
                .or_else(|| {
                    class
                        .as_ref()
                        .and_then(|value| value.get(key))
                        .filter(|value| !value.is_null())
                })
        };
        let schema = match pick("schema").and_then(serde_json::Value::as_str) {
            Some(name) => Some(
                self.schemas
                    .get(name)
                    .cloned()
                    .ok_or_else(|| format!("unknown serializer schema {name}"))?,
            ),
            None => self.defaultOptions.schema.clone(),
        };
        let validateOptions = pick("validateOptions")
            .cloned()
            .map(from_json)
            .transpose()?
            .or_else(|| self.defaultOptions.validateOptions.clone());
        Ok(StandardSchemaSerializerInterceptorOptions {
            schema,
            validateOptions,
        })
    }

    pub async fn serialize(
        &self,
        value: HttpValue,
        schema: &StandardSchema,
        options: Option<HttpValue>,
    ) -> Result<HttpValue, String> {
        match value {
            value @ HttpValue::Object(_) => self.transformToPlain(value, schema, options).await,
            HttpValue::Array(values) => Ok(HttpValue::Array(
                futures_util::future::try_join_all(
                    values
                        .into_iter()
                        .map(|value| self.transformToPlain(value, schema, options.clone())),
                )
                .await?,
            )),
            _ => Ok(value),
        }
    }
    pub async fn transformToPlain(
        &self,
        value: HttpValue,
        schema: &StandardSchema,
        options: Option<HttpValue>,
    ) -> Result<HttpValue, String> {
        if matches!(value, HttpValue::Null | HttpValue::Bool(false) | HttpValue::Integer(0) | HttpValue::Unsigned(0))
            || matches!(&value, HttpValue::Number(n) if *n == 0.0 || n.is_nan())
            || matches!(&value, HttpValue::String(s) if s.is_empty())
        {
            return Ok(value);
        }
        let result = schema
            .validate(Arc::new(value), options)
            .await
            .map_err(|issues| {
                format!(
                    "Serialization failed: {}",
                    issues
                        .into_iter()
                        .map(|issue| issue.message)
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            })?;
        asHttpValue(&result).ok_or_else(|| "schema returned an unsupported response".into())
    }
}
impl InterceptorClass for StandardSchemaSerializerInterceptor {
    fn intercept(
        self: Arc<Self>,
        context: ExecutionContextHost,
        next: CallHandler,
    ) -> InterceptorFuture {
        Box::pin(async move {
            let options = self.getContextOptions(&context)?;
            let value = next().await?;
            let Some(schema) = options.schema else {
                return Ok(value);
            };
            mapResponse(
                value,
                context.getType() == "http",
                Arc::new(move |value| {
                    let this = self.clone();
                    let schema = schema.clone();
                    let options = options.validateOptions.clone();
                    Box::pin(async move {
                        let Some(value) = asHttpValue(&value) else {
                            return Ok(value);
                        };
                        Ok(Arc::new(this.serialize(value, &schema, options).await?) as Instance)
                    })
                }),
            )
            .await
        })
    }
}
