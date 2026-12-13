use crate::{
    BodyAbortSignal, BodySource, HttpValue, StreamingBody,
    contracts::streaming_body::{ChunkFuture, StreamingBodyIterator, openStreamingBody},
};
use std::{future::Future, pin::Pin, sync::Arc};

pub type MapChunkFuture = Pin<Box<dyn Future<Output = Result<HttpValue, String>> + Send>>;
pub type ChunkMapper = Arc<dyn Fn(HttpValue) -> MapChunkFuture + Send + Sync>;

pub fn mapStreamingBody(
    body: &StreamingBody,
    project: ChunkMapper,
) -> Result<StreamingBody, String> {
    if crate::contracts::streaming_body::isStreamingBodyConsumed(body) {
        return Ok(body.clone());
    }
    let mapped = StreamingBody::new(MappedBody {
        pending: Some(body.clone()),
        source: None,
        limit: None,
        project,
    })
    .withHeaders(body.headers().clone());
    Ok(match body.errorHandler() {
        Some(handler) => mapped.withErrorHandler(handler.clone()),
        None => mapped,
    })
}
struct MappedBody {
    pending: Option<StreamingBody>,
    source: Option<StreamingBodyIterator>,
    limit: Option<usize>,
    project: ChunkMapper,
}
impl BodySource for MappedBody {
    fn next(&mut self) -> ChunkFuture<'_> {
        Box::pin(async move {
            if let Some(body) = self.pending.take() {
                let mut source = openStreamingBody(&body)?;
                if let Some(limit) = self.limit {
                    source.setSsePendingDataLength(limit);
                }
                self.source = Some(source);
            }
            let Some(source) = self.source.as_mut() else {
                return Ok(None);
            };
            match source.next().await? {
                Some(value @ (HttpValue::String(_) | HttpValue::Bytes(_))) => Ok(Some(value)),
                Some(value) => match (self.project)(value).await {
                    Ok(mapped) => Ok(Some(mapped)),
                    Err(error) => {
                        source.cancel();
                        Err(error)
                    }
                },
                None => Ok(None),
            }
        })
    }
    fn cancel(&mut self) {
        if let Some(body) = self.pending.take()
            && let Ok(mut source) = openStreamingBody(&body)
        {
            source.cancel();
        }
        if let Some(mut source) = self.source.take() {
            source.cancel();
        }
    }
    fn setSsePendingDataLength(&mut self, limit: usize) {
        self.limit = Some(limit);
        if let Some(source) = self.source.as_mut() {
            source.setSsePendingDataLength(limit);
        }
    }
    fn abortSignal(&self) -> Option<BodyAbortSignal> {
        match &self.source {
            Some(source) => source.abortSignal(),
            None => self
                .pending
                .as_ref()
                .and_then(StreamingBody::pendingAbortSignal),
        }
    }
}
