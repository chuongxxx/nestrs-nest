use super::{StreamableFileErrorHandler, StreamableFileErrorLogger, StreamableFileOptions};
use crate::{
    BodyAbortSignal, BodySource, Headers, HttpValue, Instance, IntoNativeResponse, StreamingBody,
    contracts::streaming_body::{ChunkFuture, StreamingBodyIterator, openStreamingBody},
};
use std::sync::Arc;

pub struct StreamableFile {
    stream: StreamingBody,
    options: StreamableFileOptions,
    handleError: StreamableFileErrorHandler,
    logError: StreamableFileErrorLogger,
}
impl StreamableFile {
    pub fn new(buffer: impl Into<Vec<u8>>, mut options: StreamableFileOptions) -> Self {
        let buffer = buffer.into();
        options.length.get_or_insert(buffer.len() as u64);
        Self::fromStream(
            StreamingBody::fromValues(vec![HttpValue::Bytes(buffer)]),
            options,
        )
    }
    pub fn fromStream(stream: StreamingBody, options: StreamableFileOptions) -> Self {
        Self {
            stream,
            options,
            handleError: Arc::new(|_error, response, adapter| {
                if adapter.isDestroyed(response) {
                    Ok(())
                } else if adapter.isHeadersSent(response) {
                    if response.lock().unwrap().ended {
                        adapter.end(response)
                    } else {
                        adapter.destroy(response)
                    }
                } else {
                    adapter.reply(
                        response,
                        Some(Arc::new(HttpValue::String("Bad Request".into()))),
                        Some(400),
                    )
                }
            }),
            logError: Arc::new(|error| {
                crate::Logger::new("StreamableFile").error(error.to_owned())
            }),
        }
    }
    pub fn getStream(&self) -> &StreamingBody {
        &self.stream
    }
    pub fn getHeaders(&self) -> Headers {
        let mut headers = Headers::from([(
            "content-type".into(),
            vec![
                self.options
                    .r#type
                    .clone()
                    .unwrap_or_else(|| "application/octet-stream".into()),
            ],
        )]);
        if !self.options.disposition.is_empty() {
            headers.insert(
                "content-disposition".into(),
                self.options.disposition.clone(),
            );
        }
        if let Some(length) = self.options.length {
            headers.insert("content-length".into(), vec![length.to_string()]);
        }
        headers
    }
    pub fn errorHandler(&self) -> &StreamableFileErrorHandler {
        &self.handleError
    }
    pub fn setErrorHandler(mut self, handler: StreamableFileErrorHandler) -> Self {
        self.handleError = handler;
        self
    }
    pub fn errorLogger(&self) -> &StreamableFileErrorLogger {
        &self.logError
    }
    pub fn setErrorLogger(mut self, logger: StreamableFileErrorLogger) -> Self {
        self.logError = logger;
        self
    }
}
impl IntoNativeResponse for StreamableFile {
    fn into_native_response(self) -> Result<Instance, String> {
        let headers = self.getHeaders();
        let body = StreamingBody::new(FileSource {
            stream: openStreamingBody(&self.stream)?,
            logError: self.logError,
        })
        .withHeaders(headers)
        .withErrorHandler(self.handleError);
        body.into_native_response()
    }
}

struct FileSource {
    stream: StreamingBodyIterator,
    logError: StreamableFileErrorLogger,
}
impl BodySource for FileSource {
    fn next(&mut self) -> ChunkFuture<'_> {
        Box::pin(async move {
            self.stream
                .next()
                .await
                .inspect_err(|error| (self.logError)(error))
        })
    }
    fn cancel(&mut self) {
        self.stream.cancel();
    }
    fn abortSignal(&self) -> Option<BodyAbortSignal> {
        self.stream.abortSignal()
    }
}
