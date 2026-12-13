use super::params_token_factory::ParamsTokenFactory;
use crate::injector::instance_wrapper::Instance;
pub use nest_common::contracts::pipe::*;

pub(crate) enum PipeInvocationError {
    Legacy(String),
    Typed(crate::HttpError),
}
impl From<String> for PipeInvocationError {
    fn from(error: String) -> Self {
        Self::Legacy(error)
    }
}

/// Preserve the eager path for ordinary arguments and await a deferred factory once.
pub enum PipeInput {
    Ready(Instance),
    Deferred(PipeFuture),
}
impl From<Instance> for PipeInput {
    fn from(value: Instance) -> Self {
        Self::Ready(value)
    }
}
impl<T: Send + Sync + 'static> From<std::sync::Arc<T>> for PipeInput {
    fn from(value: std::sync::Arc<T>) -> Self {
        Self::Ready(value)
    }
}
impl From<PipeFuture> for PipeInput {
    fn from(value: PipeFuture) -> Self {
        Self::Deferred(value)
    }
}
impl<F: Future<Output = Result<Instance, String>> + Send + 'static> From<std::pin::Pin<Box<F>>>
    for PipeInput
{
    fn from(value: std::pin::Pin<Box<F>>) -> Self {
        Self::Deferred(value)
    }
}
#[derive(Default)]
pub struct PipesConsumer {
    paramsTokenFactory: ParamsTokenFactory,
}
impl PipesConsumer {
    pub async fn apply(
        &self,
        value: impl Into<PipeInput>,
        metadata: ArgumentMetadata,
        pipes: &[PipeTransform],
    ) -> Result<Instance, String> {
        let token = self
            .paramsTokenFactory
            .exchangeEnumForString(metadata.r#type);
        self.applyPipes(
            value,
            PipeArgumentMetadata {
                metatype: metadata.metatype,
                r#type: token,
                data: metadata.data,
                schema: metadata.schema,
            },
            pipes,
        )
        .await
    }
    pub async fn applyPipes(
        &self,
        value: impl Into<PipeInput>,
        metadata: PipeArgumentMetadata,
        transforms: &[PipeTransform],
    ) -> Result<Instance, String> {
        let mut value = match value.into() {
            PipeInput::Ready(value) => value,
            PipeInput::Deferred(future) => {
                crate::helpers::rethrow::invoke_callback(|| future).await??
            }
        };
        for pipe in transforms {
            value = crate::helpers::rethrow::invoke_callback(|| pipe(value, metadata.clone()))
                .await??;
            if value.is::<crate::RouteFailure>() {
                break;
            }
        }
        Ok(value)
    }
    // Explicit Rust future input replaces JavaScript duck-typed thenables.
    pub async fn applyDeferred(
        &self,
        value: PipeFuture,
        metadata: ArgumentMetadata,
        pipes: &[PipeTransform],
    ) -> Result<Instance, String> {
        self.apply(value, metadata, pipes).await
    }
}
