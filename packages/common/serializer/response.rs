use crate::{
    ExecutionContextHost, HttpValue, InjectionToken, Instance, MetadataReader, MetadataTarget,
    MetadataValue, NativeResultStream, RouteFailure, StreamingBody, WebResponse,
    contracts::interceptor::InterceptorFuture,
};
use crate::{
    pipes::native_pipe::asHttpValue, serializer::CLASS_SERIALIZER_OPTIONS, utils::mapStreamingBody,
};
use futures_util::StreamExt;
use serde_json::Value;
use std::sync::Arc;

pub(super) type Project = Arc<dyn Fn(Instance) -> InterceptorFuture + Send + Sync>;

pub(super) fn contextMetadata(
    reflector: &dyn MetadataReader,
    context: &ExecutionContextHost,
) -> (Option<Value>, Option<Value>) {
    let Some(ty) = context.getClass() else {
        return (None, None);
    };
    let token = InjectionToken::Type(ty);
    let handler = context.getHandler().and_then(|method| {
        reflector
            .get(
                CLASS_SERIALIZER_OPTIONS,
                &MetadataTarget {
                    token: token.clone(),
                    method: Some(method.into()),
                },
            )
            .map(toJson)
    });
    let class = reflector
        .get(
            CLASS_SERIALIZER_OPTIONS,
            &MetadataTarget {
                token,
                method: None,
            },
        )
        .map(toJson);
    (handler, class)
}

pub(super) fn toJson(value: MetadataValue) -> Value {
    match value {
        MetadataValue::Null => Value::Null,
        MetadataValue::Bool(value) => Value::Bool(value),
        MetadataValue::Number(value) => Value::from(value),
        MetadataValue::String(value) => Value::String(value),
        MetadataValue::Array(values) => Value::Array(values.into_iter().map(toJson).collect()),
        MetadataValue::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, toJson(value)))
                .collect(),
        ),
    }
}
pub(super) fn fromJson(value: Value) -> MetadataValue {
    match value {
        Value::Null => MetadataValue::Null,
        Value::Bool(value) => MetadataValue::Bool(value),
        Value::Number(value) => value
            .as_f64()
            .map(MetadataValue::Number)
            .unwrap_or(MetadataValue::Null),
        Value::String(value) => MetadataValue::String(value),
        Value::Array(values) => MetadataValue::Array(values.into_iter().map(fromJson).collect()),
        Value::Object(values) => MetadataValue::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, fromJson(value)))
                .collect(),
        ),
    }
}

pub(super) async fn mapResponse(
    value: Instance,
    http: bool,
    project: Project,
) -> Result<Instance, String> {
    if let Some(stream) = value.downcast_ref::<NativeResultStream>() {
        let stream = stream.takeStream()?.then(move |value| {
            let project = project.clone();
            async move { mapValue(value?, http, project).await }
        });
        Ok(Arc::new(NativeResultStream::new(stream)))
    } else {
        mapValue(value, http, project).await
    }
}

async fn mapValue(value: Instance, http: bool, project: Project) -> Result<Instance, String> {
    if value.is::<RouteFailure>() {
        return Ok(value);
    }
    let mapChunk = || {
        let project = project.clone();
        Arc::new(move |chunk: HttpValue| {
            let project = project.clone();
            Box::pin(async move {
                if !matches!(chunk, HttpValue::Object(_) | HttpValue::Array(_)) {
                    return Ok(chunk);
                }
                let value = project(Arc::new(chunk)).await?;
                asHttpValue(&value)
                    .ok_or_else(|| "serializer returned an invalid stream chunk".into())
            }) as crate::utils::map_streaming_body::MapChunkFuture
        }) as crate::utils::map_streaming_body::ChunkMapper
    };
    if let Some(body) = value.downcast_ref::<StreamingBody>() {
        return if http && !crate::contracts::streaming_body::isStreamingBodyConsumed(body) {
            Ok(Arc::new(mapStreamingBody(body, mapChunk())?))
        } else {
            Ok(value)
        };
    }
    // Fetch responses are opaque. Only map an exposed async body.
    if value.is::<WebResponse>() {
        return Ok(value);
    }
    if value
        .downcast_ref::<HttpValue>()
        .is_some_and(|value| matches!(value, HttpValue::Object(_) | HttpValue::Array(_)))
        || value
            .downcast_ref::<Value>()
            .is_some_and(|value| value.is_object() || value.is_array())
    {
        project(value).await
    } else {
        Ok(value)
    }
}
