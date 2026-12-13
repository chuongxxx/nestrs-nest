use super::{
    ClassSerializerContextOptions,
    response::{contextMetadata, mapResponse},
};
use crate::pipes::native_pipe::asHttpValue;
use crate::{
    CallHandler, ExecutionContextHost, HttpValue, Instance, InterceptorClass, MetadataReader,
    NestInterceptor,
    contracts::interceptor::InterceptorFuture,
    contracts::json_value::{from_json, to_json},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{collections::HashMap, sync::Arc};

type ClassProjection =
    Arc<dyn Fn(Value, &ClassSerializerContextOptions) -> Result<Value, String> + Send + Sync>;

#[derive(Clone)]
pub struct ClassSerializerInterceptor {
    reflector: Arc<dyn MetadataReader>,
    defaultOptions: ClassSerializerContextOptions,
    types: HashMap<String, ClassProjection>,
}
impl ClassSerializerInterceptor {
    pub fn new(reflector: Arc<dyn MetadataReader>) -> Self {
        Self::withOptions(reflector, ClassSerializerContextOptions::default())
    }
    pub fn withOptions(
        reflector: Arc<dyn MetadataReader>,
        defaultOptions: ClassSerializerContextOptions,
    ) -> Self {
        Self {
            reflector,
            defaultOptions,
            types: HashMap::new(),
        }
    }
    pub fn withType<T: DeserializeOwned + Serialize>(self, name: impl Into<String>) -> Self {
        self.withTransformer::<T>(name, crate::interfaces::SerdeTransformer)
    }
    pub fn withTransformer<T>(
        self,
        name: impl Into<String>,
        transformer: impl crate::interfaces::TransformerPackage<T> + 'static,
    ) -> Self {
        self.withProjection(name, move |value, options| {
            let value = transformer.plainToInstance(value, options)?;
            transformer.classToPlain(&value, options)
        })
    }
    pub fn withProjection(
        mut self,
        name: impl Into<String>,
        project: impl Fn(Value, &ClassSerializerContextOptions) -> Result<Value, String>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.types.insert(name.into(), Arc::new(project));
        self
    }
    pub fn interceptor(self) -> NestInterceptor {
        let this = Arc::new(self);
        Arc::new(move |context, next| this.clone().intercept(context, next))
    }
    pub fn getContextOptions(
        &self,
        context: &ExecutionContextHost,
    ) -> ClassSerializerContextOptions {
        let (handler, class) = contextMetadata(self.reflector.as_ref(), context);
        let Some(Value::Object(overrides)) = handler.or(class) else {
            return self.defaultOptions.clone();
        };
        let Ok(Value::Object(mut options)) = serde_json::to_value(&self.defaultOptions) else {
            return self.defaultOptions.clone();
        };
        options.extend(overrides);
        serde_json::from_value(Value::Object(options))
            .unwrap_or_else(|_| self.defaultOptions.clone())
    }
    pub fn serialize(
        &self,
        value: &HttpValue,
        options: &ClassSerializerContextOptions,
    ) -> Result<HttpValue, String> {
        match value {
            HttpValue::Object(_) => self.transformToPlain(value, options),
            HttpValue::Array(values) => values
                .iter()
                .map(|value| self.transformToPlain(value, options))
                .collect::<Result<Vec<_>, _>>()
                .map(HttpValue::Array),
            _ => Ok(value.clone()),
        }
    }
    pub fn transformToPlain(
        &self,
        value: &HttpValue,
        options: &ClassSerializerContextOptions,
    ) -> Result<HttpValue, String> {
        if matches!(
            value,
            HttpValue::Null
                | HttpValue::Bool(false)
                | HttpValue::Integer(0)
                | HttpValue::Unsigned(0)
        ) || matches!(value, HttpValue::Number(n) if *n == 0.0 || n.is_nan())
            || matches!(value, HttpValue::String(s) if s.is_empty())
        {
            return Ok(value.clone());
        }
        let mut json = to_json(value)?;
        if let Some(name) = options.r#type.as_deref() {
            let project = self
                .types
                .get(name)
                .ok_or_else(|| format!("unknown serializer type {name}"))?;
            json = project(json, options)?;
        }
        crate::interfaces::external::transformer_package::applyExclusions(&mut json, options);
        from_json(json)
    }
}
impl InterceptorClass for ClassSerializerInterceptor {
    fn intercept(
        self: Arc<Self>,
        context: ExecutionContextHost,
        next: CallHandler,
    ) -> InterceptorFuture {
        Box::pin(async move {
            let options = Arc::new(self.getContextOptions(&context));
            let value = next().await?;
            mapResponse(
                value,
                context.getType() == "http",
                Arc::new(move |value| {
                    let this = self.clone();
                    let options = options.clone();
                    Box::pin(async move {
                        let Some(value) = asHttpValue(&value) else {
                            return Ok(value);
                        };
                        Ok(Arc::new(this.serialize(&value, &options)?) as Instance)
                    })
                }),
            )
            .await
        })
    }
}
