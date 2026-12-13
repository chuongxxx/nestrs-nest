use nest_core::{
    adapters::HttpValue,
    router::streaming_body::{
        BodyAbortSignal, BodySource, ChunkFuture, StreamingBody, StreamingBodyIterator,
        openStreamingBody,
    },
};
struct WritableChunks {
    inner: StreamingBodyIterator,
    sender: String,
}
impl BodySource for WritableChunks {
    fn next(&mut self) -> ChunkFuture<'_> {
        Box::pin(async move {
            let value = self.inner.next().await?;
            let kind = match value {
                None | Some(HttpValue::String(_) | HttpValue::Bytes(_)) => return Ok(value),
                Some(HttpValue::Number(_) | HttpValue::Integer(_) | HttpValue::Unsigned(_)) => {
                    "number"
                }
                Some(HttpValue::Bool(_)) => "boolean",
                _ => "object",
            };
            self.inner.cancel();
            Err(format!(
                "{} can only send string and Uint8Array chunks, received {kind}",
                self.sender
            ))
        })
    }
    fn cancel(&mut self) {
        self.inner.cancel()
    }
    fn abortSignal(&self) -> Option<BodyAbortSignal> {
        self.inner.abortSignal()
    }
}
/// Pull one chunk at a time, applying the same check before the first write and later writes.
pub fn toWritableChunks(body: &StreamingBody, sender: &str) -> Result<StreamingBody, String> {
    let stream = StreamingBody::new(WritableChunks {
        inner: openStreamingBody(body)?,
        sender: sender.into(),
    })
    .withHeaders(body.headers().clone());
    Ok(if let Some(handler) = body.errorHandler() {
        stream.withErrorHandler(handler.clone())
    } else {
        stream
    })
}
#[tokio::test]
async fn invalid_late_chunk_cancels_the_original_source() {
    let original = StreamingBody::fromValues(vec![
        HttpValue::String("ok".into()),
        HttpValue::Bytes(vec![7]),
        HttpValue::Bool(true),
        HttpValue::Bytes(vec![8]),
    ]);
    let safe = toWritableChunks(&original, "res.send()").unwrap();
    let mut stream = openStreamingBody(&safe).unwrap();
    assert_eq!(
        stream.next().await.unwrap(),
        Some(HttpValue::String("ok".into()))
    );
    assert_eq!(
        stream.next().await.unwrap(),
        Some(HttpValue::Bytes(vec![7]))
    );
    assert!(
        stream
            .next()
            .await
            .unwrap_err()
            .contains("received boolean")
    );
    assert!(stream.next().await.unwrap().is_none());
}
