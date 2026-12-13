//! Application-local body decoding registry. Hyper owns framing and byte limits.
use super::{HttpBodyParserOptions, HttpRequest, HttpValue};
use crate::exceptions::base_exception_filter::HttpError;
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

/// Synchronous decoder for bounded wire bytes. The request includes headers and query,
/// but its body has not been populated. Implementations must be bounded/nonblocking;
/// decompressors must enforce their own decoded-size limit.
pub type HttpBodyDecoder =
    Arc<dyn Fn(&HttpRequest, &[u8]) -> Result<HttpValue, HttpError> + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyParserType { Json, Text, Raw, UrlEncoded }
impl BodyParserType {
    pub(crate) fn mediaType(self) -> &'static str {
        match self {
            Self::Json => "application/json",
            Self::Text => "text/plain",
            Self::Raw => "application/octet-stream",
            Self::UrlEncoded => "application/x-www-form-urlencoded",
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) struct ParserMount {
    pub kind: BodyParserType,
    pub limit: Option<usize>,
    pub boundary: usize,
}
#[derive(Clone, Copy)]
pub(crate) struct ParserBoundary(pub usize);
#[derive(Clone, Default)]
pub(crate) struct BodyParserSnapshot {
    pub options: HttpBodyParserOptions,
    pub mounts: BTreeMap<String, ParserMount>,
    decoders: BTreeMap<String, HttpBodyDecoder>,
    pub multipart: Option<super::MultipartOptions>,
    pub uploadStorage: Option<super::UploadStorageSelector>,
    pub streamingUploadStorage: Option<super::StreamingUploadStorageSelector>,
    pub decompression: Option<super::DecompressionOptions>,
    pub compression: Option<super::CompressionOptions>,
}
impl BodyParserSnapshot {
    pub fn decoder(&self, content_type: &str) -> Option<&HttpBodyDecoder> {
        self.decoders.get(content_type)
    }
}
#[derive(Default)]
pub(crate) struct BodyParserRegistry(RwLock<BodyParserSnapshot>);
fn normalize(media_type: &str) -> Result<String, String> {
    let token = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'+-.^_`|~".contains(&b))
    };
    let media_type = media_type.trim();
    let (kind, subtype) = media_type
        .split_once('/')
        .ok_or("expected exact MIME type/subtype")?;
    if !token(kind) || !token(subtype) {
        return Err("invalid MIME type/subtype".into());
    }
    Ok(media_type.to_ascii_lowercase())
}
impl BodyParserRegistry {
    pub fn snapshot(&self) -> BodyParserSnapshot {
        self.0.read().unwrap().clone()
    }
    pub fn options(&self) -> HttpBodyParserOptions {
        self.0.read().unwrap().options
    }
    pub fn configure(&self, options: HttpBodyParserOptions) {
        self.0.write().unwrap().options = options;
    }
    pub fn multipart(&self, options: Option<super::MultipartOptions>) -> Result<(), String> {
        if let Some(value) = &options {
            value.validate()?;
        }
        self.0.write().unwrap().multipart = options;
        Ok(())
    }
    pub fn uploadStorage(&self, selector: Option<super::UploadStorageSelector>) {
        let old = std::mem::replace(&mut self.0.write().unwrap().uploadStorage, selector);
        drop(old);
    }
    pub fn streamingUploadStorage(&self, selector: Option<super::StreamingUploadStorageSelector>) {
        let old = std::mem::replace(
            &mut self.0.write().unwrap().streamingUploadStorage,
            selector,
        );
        drop(old);
    }
    pub fn decompression(
        &self,
        options: Option<super::DecompressionOptions>,
    ) -> Result<(), String> {
        if options.as_ref().is_some_and(|v| v.maxDecodedBytes == 0) {
            return Err("decoded body limit must be positive".into());
        }
        self.0.write().unwrap().decompression = options;
        Ok(())
    }
    pub fn compression(&self, options: Option<super::CompressionOptions>) -> Result<(), String> {
        if let Some(value) = &options {
            value.validate()?;
        }
        self.0.write().unwrap().compression = options;
        Ok(())
    }
    pub fn mount(&self, media: &str, mount: ParserMount) -> Result<(), String> {
        let key = normalize(media)?;
        // The first matching middleware consumes the body.
        self.0.write().unwrap().mounts.entry(key).or_insert(mount);
        Ok(())
    }
    pub fn register(&self, media_type: &str, decoder: HttpBodyDecoder) -> Result<(), String> {
        let name = normalize(media_type)?;
        let old = self.0.write().unwrap().decoders.insert(name, decoder);
        drop(old);
        Ok(())
    }
    pub fn remove(&self, media_type: &str) -> Result<bool, String> {
        let name = normalize(media_type)?;
        let old = self.0.write().unwrap().decoders.remove(&name);
        Ok(old.is_some())
    }
}
