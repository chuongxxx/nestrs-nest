//! Bounded, opt-in transport extensions. RawBody retains the original wire bytes.
use super::{HttpRequest, HttpValue};
use crate::exceptions::base_exception_filter::HttpError;
use bytes::Bytes;
use std::{
    collections::BTreeMap,
    convert::Infallible,
    io::{Read, Write},
};

#[derive(Clone, Debug)]
pub struct MultipartOptions {
    pub maxParts: usize,
    pub maxFiles: usize,
    pub maxFileBytes: usize,
    pub maxFieldBytes: usize,
}
impl Default for MultipartOptions {
    fn default() -> Self {
        Self {
            maxParts: 64,
            maxFiles: 8,
            maxFileBytes: 1024 * 1024,
            maxFieldBytes: 64 * 1024,
        }
    }
}
impl MultipartOptions {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.maxParts == 0
            || self.maxFiles == 0
            || self.maxFileBytes == 0
            || self.maxFieldBytes == 0
        {
            return Err("multipart limits must be positive".into());
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct DecompressionOptions {
    pub maxDecodedBytes: usize,
}
impl Default for DecompressionOptions {
    fn default() -> Self {
        Self {
            maxDecodedBytes: 1024 * 1024,
        }
    }
}
#[derive(Clone, Debug)]
pub struct CompressionOptions {
    pub minBytes: usize,
    pub maxBytes: usize,
    pub level: u32,
    /// Enable pull-based gzip of unknown-length streams (SSE excluded).
    pub streaming: bool,
}
impl Default for CompressionOptions {
    fn default() -> Self {
        Self {
            minBytes: 1024,
            maxBytes: 4 * 1024 * 1024,
            level: 4,
            streaming: false,
        }
    }
}
impl CompressionOptions {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.maxBytes == 0 || self.minBytes > self.maxBytes || self.level > 9 {
            return Err("invalid gzip compression limits or level".into());
        }
        Ok(())
    }
}

/// Decode a bounded stack of content codings in reverse order; enforce each stage limit.
pub(crate) async fn decode_content(
    mut raw: Vec<u8>,
    codings: Vec<String>,
    limit: usize,
) -> Result<Vec<u8>, HttpError> {
    if codings.len() > 4
        || codings
            .iter()
            .any(|c| !matches!(c.as_str(), "gzip" | "deflate"))
    {
        return Err(HttpError::new(415, "Unsupported Content-Encoding"));
    }
    tokio::task::spawn_blocking(move || {
        for coding in codings.into_iter().rev() {
            let reader: Box<dyn Read> = match coding.as_str() {
                "gzip" => Box::new(flate2::read::MultiGzDecoder::new(raw.as_slice())),
                "deflate" => Box::new(flate2::read::ZlibDecoder::new(raw.as_slice())),
                _ => return Err(HttpError::new(415, "Unsupported Content-Encoding")),
            };
            let mut decoded = Vec::new();
            reader
                .take((limit as u64).saturating_add(1))
                .read_to_end(&mut decoded)
                .map_err(|_| HttpError::new(400, "Invalid compressed request body"))?;
            if decoded.len() > limit {
                return Err(HttpError::new(413, "Decoded body too large"));
            }
            raw = decoded;
        }
        Ok(raw)
    })
    .await
    .map_err(|_| HttpError::Unknown("body decompression worker failed".into()))?
}

/// A pull-based decoder chain. The shared status records the original transport
/// failure even when Multer or a decoder wraps the io::Error. Each intermediate
/// decoded layer is bounded independently, not just the final multipart stream.
pub(crate) type UploadByteStream<'a> =
    std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'a>>;

pub(crate) fn bounded_upload_stream<'a>(
    stream: UploadByteStream<'a>,
    limit: usize,
    status: std::sync::Arc<std::sync::atomic::AtomicU16>,
) -> UploadByteStream<'a> {
    use futures_util::StreamExt;
    use std::sync::atomic::Ordering;
    let mut remaining = limit;
    Box::pin(stream.map(move |chunk| match chunk {
        Ok(bytes) if bytes.len() <= remaining => {
            remaining -= bytes.len();
            Ok(bytes)
        }
        Ok(_) => {
            let _ = status.compare_exchange(0, 413, Ordering::AcqRel, Ordering::Acquire);
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "request body limit exceeded",
            ))
        }
        Err(error) => {
            let _ = status.compare_exchange(0, 400, Ordering::AcqRel, Ordering::Acquire);
            Err(error)
        }
    }))
}

pub(crate) fn decode_upload_stream<'a>(
    mut stream: UploadByteStream<'a>,
    codings: &[String],
    limit: usize,
    status: std::sync::Arc<std::sync::atomic::AtomicU16>,
) -> Result<UploadByteStream<'a>, HttpError> {
    use async_compression::tokio::bufread::{GzipDecoder, ZlibDecoder};
    use tokio_util::io::{ReaderStream, StreamReader};
    if codings.len() > 4
        || codings
            .iter()
            .any(|coding| !matches!(coding.as_str(), "gzip" | "deflate"))
    {
        return Err(HttpError::new(415, "Unsupported Content-Encoding"));
    }
    for coding in codings.iter().rev() {
        // StreamReader implements AsyncBufRead. Multi-member decoding consumes
        // the complete input and detects invalid trailing bytes instead of
        // silently treating a decoder's first member as end-of-request.
        let input = StreamReader::new(stream);
        let decoded: UploadByteStream<'a> = match coding.as_str() {
            "gzip" => {
                let mut decoder = GzipDecoder::new(input);
                decoder.multiple_members(true);
                Box::pin(ReaderStream::new(decoder))
            }
            "deflate" => {
                let mut decoder = ZlibDecoder::new(input);
                decoder.multiple_members(true);
                Box::pin(ReaderStream::new(decoder))
            }
            _ => unreachable!("validated content coding"),
        };
        stream = bounded_upload_stream(decoded, limit, status.clone());
    }
    Ok(stream)
}

pub(crate) fn insert_field(
    values: &mut BTreeMap<String, HttpValue>,
    name: String,
    value: HttpValue,
) {
    use std::collections::btree_map::Entry;
    match values.entry(name) {
        Entry::Vacant(slot) => {
            slot.insert(value);
        }
        Entry::Occupied(mut slot) => match slot.get_mut() {
            HttpValue::Array(items) => items.push(value),
            old => {
                *old = HttpValue::Array(vec![old.clone(), value]);
            }
        },
    }
}
/// Parse bounded buffered payloads through the same chunk consumer as streaming
/// HTTP. Only file storage selected for streaming avoids buffering a file.
pub async fn parse_multipart(
    request: &mut HttpRequest,
    body: Vec<u8>,
    limits: &MultipartOptions,
    selector: Option<&super::UploadStorageSelector>,
    streaming: Option<&super::StreamingUploadStorageSelector>,
) -> Result<(), HttpError> {
    let stream = futures_util::stream::once(async move { Ok::<_, Infallible>(Bytes::from(body)) });
    parse_multipart_stream(request, stream, limits, selector, streaming).await
}

/// The caller owns aggregate wire-byte limits, including epilogue bytes.
pub(crate) async fn parse_multipart_stream<S, E>(
    request: &mut HttpRequest,
    stream: S,
    limits: &MultipartOptions,
    selector: Option<&super::UploadStorageSelector>,
    streaming: Option<&super::StreamingUploadStorageSelector>,
) -> Result<(), HttpError>
where
    S: futures_util::Stream<Item = Result<Bytes, E>> + Send,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let boundary = multer::parse_boundary(request.header("content-type").unwrap_or(""))
        .map_err(|_| HttpError::new(400, "Invalid multipart boundary"))?;
    if boundary.is_empty() || boundary.len() > 70 {
        return Err(HttpError::new(400, "Invalid multipart boundary"));
    }
    let mut multipart = multer::Multipart::new(stream, boundary);
    let mut fields = BTreeMap::new();
    let mut files = Vec::new();
    let mut parts = 0usize;
    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|_| HttpError::new(400, "Malformed multipart body"))?
    {
        parts += 1;
        if parts > limits.maxParts {
            return Err(HttpError::new(413, "Too many multipart parts"));
        }
        let name = field
            .name()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| HttpError::new(400, "Multipart field name missing"))?
            .to_owned();
        if name.split(['[',']','.']).any(|part|part == "__proto__")
            || name.contains("constructor[prototype]") || name.contains("constructor.prototype") {
            return Err(HttpError::new(400, "Invalid field name"));
        }
        if name.matches('[').count() > 32 {
            return Err(HttpError::new(400, "Field name nesting too deep"));
        }
        for index in name.split('[').skip(1).filter_map(|part|part.split_once(']').map(|(key,_)|key)) {
            if !index.is_empty() && index.bytes().all(|b|b.is_ascii_digit())
                && index.parse::<usize>().unwrap_or(usize::MAX)>1000 {
                return Err(HttpError::new(400,"Field name array index too large"));
            }
        }
        let filename = field.file_name().map(str::to_owned);
        let mime = field
            .content_type()
            .map(ToString::to_string)
            .unwrap_or_else(|| "application/octet-stream".into());
        let max = if filename.is_some() {
            if files.len() >= limits.maxFiles {
                return Err(HttpError::new(413, "Too many uploaded files"));
            }
            limits.maxFileBytes
        } else {
            limits.maxFieldBytes
        };
        let mut metadata = filename.map(|filename| super::UploadMetadata {
            fieldName: name.clone(),
            originalName: filename,
            contentType: mime,
            size: 0,
        });
        let mut writer = if let (Some(selector), Some(metadata)) = (streaming, metadata.as_ref()) {
            let engine = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                selector(request, metadata)
            }))
            .map_err(|_| HttpError::Unknown("upload storage selector panicked".into()))??;
            match engine {
                Some(engine) => Some(
                    crate::helpers::rethrow::invoke_callback(|| engine.begin(metadata.clone()))
                        .await
                        .map_err(HttpError::Unknown)??,
                ),
                None => None,
            }
        } else {
            None
        };
        let mut buffer = Vec::new();
        let mut size = 0usize;
        while let Some(chunk) = field
            .chunk()
            .await
            .map_err(|_| HttpError::new(400, "Malformed multipart field"))?
        {
            if chunk.len() > max.saturating_sub(size) {
                return Err(HttpError::new(413, "Multipart field too large"));
            }
            size += chunk.len();
            if let Some(writer) = &mut writer {
                // The call owns the Bytes chunk and is awaited before reading the
                // next one: no unbounded producer queue or whole-file allocation.
                // Catch synchronous and polling panics at the storage boundary.
                use futures_util::FutureExt;
                let result = std::panic::AssertUnwindSafe(async { writer.write(chunk).await })
                    .catch_unwind()
                    .await
                    .map_err(|_| HttpError::Unknown("upload writer panicked".into()))?;
                result?;
            } else {
                buffer.extend_from_slice(&chunk);
            }
        }
        if let Some(mut metadata) = metadata.take() {
            metadata.size = size as u64;
            let stored = if let Some(writer) = writer {
                crate::helpers::rethrow::invoke_callback(|| writer.finish())
                    .await
                    .map_err(HttpError::Unknown)??
            } else {
                let engine = if let Some(selector) = selector {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        selector(request, &metadata)
                    }))
                    .map_err(|_| HttpError::Unknown("upload storage selector panicked".into()))??
                } else {
                    None
                };
                match engine {
                    Some(engine) => crate::helpers::rethrow::invoke_callback(|| {
                        engine.store(metadata.clone(), buffer)
                    })
                    .await
                    .map_err(HttpError::Unknown)??,
                    None => super::UploadStorageResult::memory(buffer),
                }
            };
            files.push(super::StoredUpload::new(metadata, stored));
        } else {
            let text = String::from_utf8(buffer)
                .map_err(|_| HttpError::new(400, "Invalid UTF-8 multipart field"))?;
            insert_field(&mut fields, name, HttpValue::String(text));
        }
    }
    request.body = HttpValue::Object(fields);
    request.file = if files.len() == 1 {
        files.first().map(|file| file.value.clone())
    } else {
        None
    };
    request.files = Some(HttpValue::Array(
        files.iter().map(|file| file.value.clone()).collect(),
    ));
    request.extensions.insert(super::StoredUploads(files));
    Ok(())
}

/// RFC 9110 Accept-Encoding weights in thousandths (no floating point,
/// exponent syntax, NaN, or more than three decimal places). A missing field
/// permits every coding; a present but empty field requests identity only.
pub(crate) struct EncodingPreferences {
    present: bool,
    quality: BTreeMap<String, u16>,
}
impl EncodingPreferences {
    pub fn parse(lines: &[String]) -> Self {
        let mut quality = BTreeMap::<String, u16>::new();
        for line in lines {
            for item in line.split(',') {
                let mut parts = item.trim().split(';');
                let name = parts.next().unwrap_or("").trim().to_ascii_lowercase();
                if name.is_empty()
                    || !name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
                {
                    continue;
                }
                let mut q = 1000;
                if let Some(parameter) = parts.next() {
                    q = parameter
                        .trim()
                        .split_once('=')
                        .filter(|(k, _)| k.trim().eq_ignore_ascii_case("q"))
                        .and_then(|(_, v)| Self::qvalue(v.trim()))
                        .unwrap_or(0);
                    if parts.next().is_some() {
                        q = 0;
                    }
                }
                quality
                    .entry(name)
                    .and_modify(|old| *old = (*old).min(q))
                    .or_insert(q);
            }
        }
        Self {
            present: !lines.is_empty(),
            quality,
        }
    }
    fn qvalue(value: &str) -> Option<u16> {
        let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
        if !matches!(whole, "0" | "1")
            || fraction.len() > 3
            || !fraction.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let f = fraction
            .bytes()
            .fold(0u16, |n, b| n * 10 + u16::from(b - b'0'))
            * 10u16.pow((3 - fraction.len()) as u32);
        if whole == "1" {
            (f == 0).then_some(1000)
        } else {
            Some(f)
        }
    }
    pub fn quality(&self, coding: &str) -> u16 {
        if !self.present {
            return 1000;
        }
        if let Some(q) = self.quality.get(coding) {
            return *q;
        }
        if coding == "identity" {
            return if self.quality.get("*") == Some(&0) {
                0
            } else {
                1000
            };
        }
        self.quality.get("*").copied().unwrap_or(0)
    }
    pub fn prefers_gzip(&self) -> bool {
        self.present && self.quality("gzip") > 0 && self.quality("gzip") >= self.quality("identity")
    }
    pub fn accepts_identity(&self) -> bool {
        self.quality("identity") > 0
    }
}
pub(crate) fn accepts_gzip(lines: &[String]) -> bool {
    EncodingPreferences::parse(lines).prefers_gzip()
}
pub(crate) fn compressible(content_type: &str) -> bool {
    let content_type = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    (content_type.starts_with("text/") && content_type != "text/event-stream")
        || matches!(
            content_type.as_str(),
            "application/json" | "application/javascript" | "application/xml" | "image/svg+xml"
        )
        || content_type.ends_with("+json")
        || content_type.ends_with("+xml")
}
pub(crate) async fn gzip(bytes: Bytes, level: u32) -> Result<Bytes, String> {
    tokio::task::spawn_blocking(move || {
        let mut encoder =
            flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(level));
        encoder.write_all(&bytes).map_err(|e| e.to_string())?;
        encoder.finish().map(Bytes::from).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}
