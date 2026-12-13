//! Bounded, pull-based native static-file middleware. Only explicitly configured, trusted
//! asset directories are served. No upload writes or directory listings.
use super::{AbstractHttpAdapter, HttpRequest, HttpValue, ResponseRef};
use crate::{
    exceptions::base_exception_filter::HttpError, middleware::builder::Middleware,
    router::router_proxy::RouterProxyCallback,
};
use std::{
    fs::{self, File},
    future::Future,
    io::{Seek, SeekFrom},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Debug)]
pub struct StaticAssetsMount {
    pub root: PathBuf,
    pub options: StaticAssetsOptions,
}
#[derive(Clone, Debug)]
pub struct StaticAssetsOptions {
    pub mountPath: String,
    pub indexFile: Option<String>,
    pub maxFileBytes: usize,
    pub cacheControl: String,
    pub allowDotfiles: bool,
}
pub type TransformIndexHtml = Arc<
    dyn Fn(
            String,
            Arc<HttpRequest>,
        ) -> Pin<Box<dyn Future<Output = Result<String, HttpError>> + Send>>
        + Send
        + Sync,
>;

pub struct StaticAssetsFallbackOptions {
    pub matches: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    pub transformIndexHtml: Option<TransformIndexHtml>,
    pub indexFiles: Option<Vec<String>>,
}
impl Default for StaticAssetsOptions {
    fn default() -> Self {
        Self {
            mountPath: "/".into(),
            indexFile: Some("index.html".into()),
            maxFileBytes: 16 * 1024 * 1024,
            cacheControl: "public, max-age=0".into(),
            allowDotfiles: false,
        }
    }
}
fn component(name: &str, dotfiles: bool) -> bool {
    if name.is_empty()
        || name == "."
        || name == ".."
        || (!dotfiles && name.starts_with('.'))
        || name.ends_with(['.', ' '])
        || name
            .chars()
            .any(|c| c.is_control() || "/\\:<>|?*\"".contains(c))
    {
        return false;
    }
    let base = name.split('.').next().unwrap_or("").to_ascii_uppercase();
    !matches!(
        base.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !((base.starts_with("COM") || base.starts_with("LPT"))
        && base.len() == 4
        && base.as_bytes()[3].is_ascii_digit())
}
fn decode_segment(value: &str) -> Result<String, HttpError> {
    let mut result = Vec::with_capacity(value.len());
    let mut i = 0;
    let bytes = value.as_bytes();
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let pair = bytes
                .get(i + 1..i + 3)
                .ok_or_else(|| HttpError::new(400, "Invalid asset path"))?;
            let a = (pair[0] as char)
                .to_digit(16)
                .ok_or_else(|| HttpError::new(400, "Invalid asset path"))?;
            let b = (pair[1] as char)
                .to_digit(16)
                .ok_or_else(|| HttpError::new(400, "Invalid asset path"))?;
            result.push((a * 16 + b) as u8);
            i += 3;
        } else {
            result.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(result).map_err(|_| HttpError::new(400, "Invalid asset path"))
}
const FILE_CHUNK: usize = 64 * 1024;

/// Metadata validator is deliberately weak: it does not assert byte identity.
/// Files must reside in trusted roots; callers publishing assets should replace
/// files atomically rather than modify a file while an open descriptor serves it.
struct Validators {
    etag: String,
    modified: Option<SystemTime>,
}
impl Validators {
    fn new(metadata: &fs::Metadata) -> Self {
        let timestamp = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok());
        let modified = timestamp
            .filter(|d| d.as_secs() < 253_402_300_800)
            .and_then(|d| UNIX_EPOCH.checked_add(std::time::Duration::from_secs(d.as_secs())));
        let etag = format!(
            "W/\"{:x}-{:x}-{:x}\"",
            metadata.len(),
            timestamp.map_or(0, |d| d.as_secs()),
            timestamp.map_or(0, |d| d.subsec_nanos())
        );
        Self { etag, modified }
    }
    fn matches(&self, header: &str, weak: bool) -> bool {
        if header.trim() == "*" {
            return true;
        }
        // A comma may be part of a quoted entity-tag. Split only outside quotes.
        let mut quoted = false;
        let mut start = 0;
        let mut matched = false;
        let mut check = |value: &str| {
            let value = value.trim();
            let own = self.etag.as_str();
            let (a, b) = if weak {
                (
                    value.strip_prefix("W/").unwrap_or(value),
                    own.strip_prefix("W/").unwrap_or(own),
                )
            } else {
                (value, own)
            };
            if (weak || (!a.starts_with("W/") && !b.starts_with("W/"))) && a == b {
                matched = true;
            }
        };
        for (i, c) in header.char_indices() {
            if c == '"' {
                quoted = !quoted;
            }
            if c == ',' && !quoted {
                check(&header[start..i]);
                start = i + 1;
            }
        }
        if !quoted {
            check(&header[start..]);
        }
        matched
    }
    fn not_modified_since(&self, date: &str) -> Option<bool> {
        Some(self.modified? <= httpdate::parse_http_date(date).ok()?)
    }
    fn precondition(&self, request: &HttpRequest) -> Option<u16> {
        let if_match = request
            .headerValues("if-match")
            .cloned()
            .collect::<Vec<_>>();
        if !if_match.is_empty() {
            if !self.matches(&if_match.join(","), false) {
                return Some(412);
            }
        } else if request.headerValues("if-unmodified-since").count() == 1
            && request
                .header("if-unmodified-since")
                .and_then(|v| self.not_modified_since(v))
                == Some(false)
        {
            return Some(412);
        }
        let if_none = request
            .headerValues("if-none-match")
            .cloned()
            .collect::<Vec<_>>();
        if !if_none.is_empty() {
            if self.matches(&if_none.join(","), true) {
                return Some(304);
            }
        } else if request.headerValues("if-modified-since").count() == 1
            && request
                .header("if-modified-since")
                .and_then(|v| self.not_modified_since(v))
                == Some(true)
        {
            return Some(304);
        }
        None
    }
    fn permit_range(&self, request: &HttpRequest) -> bool {
        // A weak ETag cannot satisfy If-Range. For trusted atomically published
        // files, accept an exact HTTP date at least 60 seconds old; more recent
        // timestamps are not reliable validators at HTTP-date precision.
        let mut values = request.headerValues("if-range");
        let Some(value) = values.next() else {
            return true;
        };
        if values.next().is_some() {
            return false;
        }
        let Some(modified) = self.modified else {
            return false;
        };
        httpdate::parse_http_date(value).ok() == Some(modified)
            && SystemTime::now()
                .duration_since(modified)
                .is_ok_and(|age| age.as_secs() >= 60)
    }
}
struct Asset {
    path: PathBuf,
    size: u64,
    mime: String,
    file: Option<File>,
    length: u64,
    range: Option<(u64, u64, u64)>,
    multipart: Option<MultipartRanges>,
    validators: Validators,
    status: u16,
}
const MAX_RANGES: usize = 16;
#[derive(Debug)]
enum RangeSelection {
    Ignore,
    Unsatisfiable,
    Selected(Vec<(u64, u64)>),
}
/// Malformed or unsupported units are ignored; valid sets with no satisfiable
/// interval get 416. Bound both parsing and response part count.
fn requested_ranges(header: &str, size: u64) -> RangeSelection {
    let Some((unit, specs)) = header.trim().split_once('=') else {
        return RangeSelection::Ignore;
    };
    if !unit.eq_ignore_ascii_case("bytes") {
        return RangeSelection::Ignore;
    }
    let parse = |s: &str| -> Option<u64> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        // An arbitrarily large decimal offset is effectively beyond a u64 file.
        Some(s.bytes().fold(0u64, |n, b| {
            n.saturating_mul(10).saturating_add(u64::from(b - b'0'))
        }))
    };
    let mut ranges = Vec::new();
    for (i, spec) in specs.split(',').enumerate() {
        if i >= MAX_RANGES {
            return RangeSelection::Ignore;
        }
        let Some((first, last)) = spec.trim().split_once('-') else {
            return RangeSelection::Ignore;
        };
        if first.is_empty() {
            let Some(suffix) = parse(last) else {
                return RangeSelection::Ignore;
            };
            if suffix != 0 && size != 0 {
                ranges.push((size.saturating_sub(suffix), size - 1));
            }
        } else {
            let Some(start) = parse(first) else {
                return RangeSelection::Ignore;
            };
            let end = if last.is_empty() {
                u64::MAX
            } else {
                let Some(value) = parse(last) else {
                    return RangeSelection::Ignore;
                };
                value
            };
            if end < start {
                return RangeSelection::Ignore;
            }
            if start < size {
                ranges.push((start, end.min(size - 1)));
            }
        }
    }
    if ranges.is_empty() {
        return RangeSelection::Unsatisfiable;
    }
    // Coalesce overlapping/adjacent ranges, retaining the request order for
    // disjoint parts. This prevents repeated ranges amplifying transfer size.
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (mut start, mut end) in ranges {
        let mut at = merged.len();
        let mut i = 0;
        while i < merged.len() {
            let (a, b) = merged[i];
            if a <= end.saturating_add(1) && start <= b.saturating_add(1) {
                start = start.min(a);
                end = end.max(b);
                at = at.min(i);
                merged.remove(i);
                i = 0;
            } else {
                i += 1;
            }
        }
        merged.insert(at.min(merged.len()), (start, end));
    }
    RangeSelection::Selected(merged)
}
struct MultipartRanges {
    boundary: String,
    parts: std::collections::VecDeque<RangePart>,
}
enum RangePart {
    Bytes(Vec<u8>),
    File { start: u64, len: u64 },
}
impl MultipartRanges {
    fn new(mime: &str, size: u64, ranges: Vec<(u64, u64)>) -> Result<(Self, u64), String> {
        let mut random = [0u8; 24];
        getrandom::fill(&mut random).map_err(|_| "multipart range boundary entropy unavailable")?;
        let boundary = format!(
            "nest-{}",
            random
                .iter()
                .map(|v| format!("{v:02x}"))
                .collect::<String>()
        );
        let mut length = 0u64;
        let mut parts = std::collections::VecDeque::new();
        for (start, end) in ranges {
            let header = format!("--{boundary}\r\nContent-Type: {mime}\r\nContent-Range: bytes {start}-{end}/{size}\r\n\r\n").into_bytes();
            let len = end - start + 1;
            length = length
                .checked_add(header.len() as u64)
                .and_then(|v| v.checked_add(len))
                .and_then(|v| v.checked_add(2))
                .ok_or("multipart range length overflow")?;
            parts.push_back(RangePart::Bytes(header));
            parts.push_back(RangePart::File { start, len });
            parts.push_back(RangePart::Bytes(b"\r\n".to_vec()));
        }
        let footer = format!("--{boundary}--\r\n").into_bytes();
        length = length
            .checked_add(footer.len() as u64)
            .ok_or("multipart range length overflow")?;
        parts.push_back(RangePart::Bytes(footer));
        Ok((Self { boundary, parts }, length))
    }
}
struct MultiFileSource {
    file: Option<tokio::fs::File>,
    parts: std::collections::VecDeque<RangePart>,
    remaining: u64,
}
impl crate::router::streaming_body::BodySource for MultiFileSource {
    fn next(&mut self) -> crate::router::streaming_body::ChunkFuture<'_> {
        Box::pin(async move {
            use tokio::io::{AsyncReadExt, AsyncSeekExt};
            let file = self.file.as_mut().ok_or("static file source closed")?;
            loop {
                if self.remaining > 0 {
                    let mut data = vec![0; self.remaining.min(FILE_CHUNK as u64) as usize];
                    let read = file
                        .read(&mut data)
                        .await
                        .map_err(|_| "static asset read failed")?;
                    if read == 0 {
                        return Err("static asset truncated while streaming".into());
                    }
                    self.remaining -= read as u64;
                    data.truncate(read);
                    return Ok(Some(HttpValue::Bytes(data)));
                }
                match self.parts.pop_front() {
                    Some(RangePart::Bytes(data)) => return Ok(Some(HttpValue::Bytes(data))),
                    Some(RangePart::File { start, len }) => {
                        file.seek(SeekFrom::Start(start))
                            .await
                            .map_err(|_| "static asset seek failed")?;
                        self.remaining = len;
                    }
                    None => return Ok(None),
                }
            }
        })
    }
    fn cancel(&mut self) {
        self.parts.clear();
        self.file.take();
        self.remaining = 0;
    }
}
enum AssetResult {
    Missing,
    RangeNotSatisfiable(u64),
    TooLarge,
    Found(Asset),
}
fn load(
    root: &Path,
    relative: &Path,
    options: &StaticAssetsOptions,
    indexes: &[String],
    request: &HttpRequest,
) -> Result<AssetResult, String> {
    let canonical = match root.join(relative).canonicalize() {
        Ok(path) if path.starts_with(root) => path,
        Ok(_) => return Ok(AssetResult::Missing),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(AssetResult::Missing);
        }
        Err(_) => return Err("static asset lookup failed".into()),
    };
    let path = if canonical.is_dir() {
        let mut file = None;
        for index in indexes {
            match canonical.join(index).canonicalize() {
                Ok(path) if path.starts_with(root) && path.is_file() => {
                    file = Some(path);
                    break;
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err("static asset index lookup failed".into()),
            }
        }
        let Some(file) = file else {
            return Ok(AssetResult::Missing);
        };
        file
    } else {
        canonical
    };
    // Trusted roots only: canonicalize/open does not defeat hostile symlink races.
    if !options.allowDotfiles
        && path.strip_prefix(root).ok().is_none_or(|relative| {
            relative
                .components()
                .any(|part| part.as_os_str().to_string_lossy().starts_with('.'))
        })
    {
        return Ok(AssetResult::Missing);
    }
    if !fs::metadata(&path)
        .map_err(|_| "static asset metadata failed")?
        .is_file()
    {
        return Ok(AssetResult::Missing);
    }
    let mut file = File::open(&path).map_err(|_| "static asset open failed")?;
    let metadata = file
        .metadata()
        .map_err(|_| "static asset metadata failed")?;
    if !metadata.is_file() {
        return Ok(AssetResult::Missing);
    }
    let validators = Validators::new(&metadata);
    let size = metadata.len();
    let mime = mime_guess::from_path(&path)
        .first_or_octet_stream()
        .to_string();
    if let Some(status) = validators.precondition(request) {
        return Ok(AssetResult::Found(Asset {
            path,
            size,
            mime,
            file: None,
            length: 0,
            range: None,
            multipart: None,
            validators,
            status,
        }));
    }
    let mut selected = None;
    let mut multipart = None;
    let mut length = size;
    if request.method == "GET"
        && validators.permit_range(request)
        && request.headerValues("range").count() == 1
        && let Some(header) = request.header("range")
    {
        match requested_ranges(header, size) {
            RangeSelection::Ignore => {}
            RangeSelection::Unsatisfiable => return Ok(AssetResult::RangeNotSatisfiable(size)),
            RangeSelection::Selected(ranges) if ranges.len() == 1 => {
                let (start, end) = ranges[0];
                selected = Some((start, end, size));
                length = end - start + 1;
            }
            RangeSelection::Selected(ranges) => {
                let (parts, total) = MultipartRanges::new(&mime, size, ranges)?;
                length = total;
                multipart = Some(parts);
            }
        }
    }
    if length > options.maxFileBytes as u64 {
        return Ok(AssetResult::TooLarge);
    }
    if let Some((start, _, _)) = selected {
        file.seek(SeekFrom::Start(start))
            .map_err(|_| "static asset seek failed")?;
    }
    Ok(AssetResult::Found(Asset {
        path,
        size,
        mime,
        file: (request.method != "HEAD" && length > 0).then_some(file),
        length,
        range: selected,
        status: if selected.is_some() || multipart.is_some() {
            206
        } else {
            200
        },
        multipart,
        validators,
    }))
}
/// A file descriptor is owned by the response, not opened by every chunk. Reads
/// are bounded and cancellation drops the descriptor. A truncated file fails.
struct FileSource {
    file: Option<tokio::fs::File>,
    remaining: u64,
}
impl crate::router::streaming_body::BodySource for FileSource {
    fn next(&mut self) -> crate::router::streaming_body::ChunkFuture<'_> {
        Box::pin(async move {
            use tokio::io::AsyncReadExt;
            if self.remaining == 0 {
                self.file.take();
                return Ok(None);
            }
            let file = self.file.as_mut().ok_or("static file source closed")?;
            let mut data = vec![0; self.remaining.min(FILE_CHUNK as u64) as usize];
            let n = file
                .read(&mut data)
                .await
                .map_err(|_| "static asset read failed")?;
            if n == 0 {
                return Err("static asset truncated while streaming".into());
            }
            data.truncate(n);
            self.remaining -= n as u64;
            Ok(Some(HttpValue::Bytes(data)))
        })
    }
    fn cancel(&mut self) {
        self.file.take();
        self.remaining = 0;
    }
}
fn relative_path(
    request: &HttpRequest,
    options: &StaticAssetsOptions,
) -> Result<Option<PathBuf>, HttpError> {
    if request.method != "GET" && request.method != "HEAD" {
        return Ok(None);
    }
    let path = request.path.split('?').next().unwrap_or("");
    let Some(relative) = path.strip_prefix(&options.mountPath) else {
        return Ok(None);
    };
    if options.mountPath != "/" && !relative.is_empty() && !relative.starts_with('/') {
        return Ok(None);
    }
    let mut result = PathBuf::new();
    for segment in relative.split('/').filter(|s| !s.is_empty()) {
        let segment = decode_segment(segment)?;
        if !component(&segment, options.allowDotfiles) {
            return Err(HttpError::new(403, "Invalid asset path"));
        }
        result.push(segment);
    }
    Ok(Some(result))
}
async fn send(
    adapter: &dyn AbstractHttpAdapter,
    response: &ResponseRef,
    asset: Asset,
    head: bool,
    options: &StaticAssetsOptions,
    set_headers: Option<&StaticHeaders>,
) -> Result<(), HttpError> {
    let header = |name: &str, value: &str| {
        adapter
            .setHeader(response, name, value)
            .map_err(HttpError::Unknown)
    };
    if let Some(multipart) = &asset.multipart {
        header(
            "content-type",
            &format!("multipart/byteranges; boundary={}", multipart.boundary),
        )?;
    } else {
        header("content-type", &asset.mime)?;
    }
    header("x-content-type-options", "nosniff")?;
    if !options.cacheControl.is_empty() {
        header("cache-control", &options.cacheControl)?;
    }
    header("etag", &asset.validators.etag)?;
    if let Some(modified) = asset.validators.modified {
        header("last-modified", &httpdate::fmt_http_date(modified))?;
    }
    header("accept-ranges", "bytes")?;
    if let Some((start, end, size)) = asset.range {
        header("content-range", &format!("bytes {start}-{end}/{size}"))?;
    }
    if let Some(callback) = set_headers {
        callback(adapter, response, &asset.path, asset.size).map_err(HttpError::Unknown)?;
    }
    if asset.status == 304 || asset.status == 412 {
        return adapter
            .reply(response, None, Some(asset.status))
            .map_err(HttpError::Unknown);
    }
    if head || asset.length == 0 {
        header("content-length", &asset.length.to_string())?;
        return adapter
            .reply(response, None, Some(asset.status))
            .map_err(HttpError::Unknown);
    }
    let file = asset
        .file
        .ok_or_else(|| HttpError::Unknown("static asset missing descriptor".into()))?;
    use crate::router::streaming_body::{
        StreamingBody, openStreamingBody, toReadable, toResponseChunk,
    };
    let file = Some(tokio::fs::File::from_std(file));
    let body = if let Some(multipart) = asset.multipart {
        StreamingBody::new(MultiFileSource {
            file,
            parts: multipart.parts,
            remaining: 0,
        })
    } else {
        StreamingBody::new(FileSource {
            file,
            remaining: asset.length,
        })
    };
    let mut iterator = openStreamingBody(&body).map_err(HttpError::Unknown)?;
    let first = iterator
        .next()
        .await
        .map_err(HttpError::Unknown)?
        .ok_or_else(|| HttpError::Unknown("static asset unexpectedly empty".into()))?;
    let readable = toReadable(
        iterator,
        toResponseChunk(first).map_err(HttpError::Unknown)?,
    )
    .withLength(asset.length);
    adapter
        .stream(response.clone(), readable, Some(asset.status))
        .await
        .map_err(HttpError::Unknown)
}
pub type StaticHeaders = Arc<dyn Fn(&dyn AbstractHttpAdapter, &ResponseRef, &Path, u64)
    -> Result<(), String> + Send + Sync>;

pub fn middlewareWithHeaders(
    root: &Path,
    options: StaticAssetsOptions,
    indexes: Option<Vec<String>>,
    adapter: Arc<dyn AbstractHttpAdapter>,
    headers: Option<StaticHeaders>,
) -> Result<Middleware, String> {
    let mut mounted = mount(root, options, indexes, adapter)?;
    mounted.headers = headers;
    Ok(mounted.middleware())
}

pub(crate) fn middleware(
    root: &Path,
    options: StaticAssetsOptions,
    adapter: Arc<dyn AbstractHttpAdapter>,
) -> Result<Middleware, String> {
    Ok(mount(root, options, None, adapter)?.middleware())
}

pub(crate) fn middleware_with_fallback(
    root: &Path,
    options: StaticAssetsOptions,
    mut fallback: StaticAssetsFallbackOptions,
    adapter: Arc<dyn AbstractHttpAdapter>,
) -> Result<(Middleware, RouterProxyCallback), String> {
    let mount = mount(root, options, fallback.indexFiles.take(), adapter)?;
    Ok((mount.clone().middleware(), mount.fallback(fallback)))
}

#[derive(Clone)]
struct StaticMount {
    headers: Option<StaticHeaders>,
    root: Arc<PathBuf>,
    options: Arc<StaticAssetsOptions>,
    indexes: Arc<[String]>,
    adapter: Arc<dyn AbstractHttpAdapter>,
}

fn mount(
    root: &Path,
    mut options: StaticAssetsOptions,
    indexes: Option<Vec<String>>,
    adapter: Arc<dyn AbstractHttpAdapter>,
) -> Result<StaticMount, String> {
    let root = root
        .canonicalize()
        .map_err(|_| "static assets root unavailable")?;
    if !root.is_dir() || options.maxFileBytes == 0 {
        return Err("invalid static assets root/limit".into());
    }
    if !options.mountPath.starts_with('/')
        || options.mountPath.contains(['?', '#', '%', '\\'])
        || options.mountPath.chars().any(char::is_control)
    {
        return Err("invalid static mount path".into());
    }
    while options.mountPath.len() > 1 && options.mountPath.ends_with('/') {
        options.mountPath.pop();
    }
    if options
        .mountPath
        .split('/')
        .skip(1)
        .any(|segment| !segment.is_empty() && !component(segment, true))
    {
        return Err("invalid static mount path".into());
    }
    let indexes = indexes.unwrap_or_else(|| options.indexFile.iter().cloned().collect());
    if indexes
        .iter()
        .any(|file| !component(file, options.allowDotfiles))
    {
        return Err("invalid static index filename".into());
    }
    if options.cacheControl.bytes().any(|b| b == 127 || b < 32) {
        return Err("invalid static cache-control".into());
    }
    Ok(StaticMount {
        headers: None,
        root: Arc::new(root),
        options: Arc::new(options),
        indexes: Arc::from(indexes),
        adapter,
    })
}

impl StaticMount {
    fn middleware(self) -> Middleware {
        Arc::new(move |request, response, next| {
            let mount = self.clone();
            Box::pin(async move {
                let Some(relative) = relative_path(&request, &mount.options)? else {
                    return next().await;
                };
                if mount.serve(request, response, relative).await? {
                    return Ok(());
                }
                next().await
            })
        })
    }

    fn fallback(self, fallback: StaticAssetsFallbackOptions) -> RouterProxyCallback {
        let fallback = Arc::new(fallback);
        Arc::new(move |request, response| {
            let (mount, fallback) = (self.clone(), fallback.clone());
            Box::pin(async move {
                let path = request.path.split('?').next().unwrap_or("");
                if !(fallback.matches)(path) || relative_path(&request, &mount.options)?.is_none() {
                    return Ok(());
                }
                if let Some(transform) = &fallback.transformIndexHtml {
                    return mount.transformed_index(request, response, transform).await;
                }
                mount
                    .serve(request, response, PathBuf::from("index.html"))
                    .await?;
                Ok(())
            })
        })
    }

    async fn serve(
        &self,
        request: Arc<HttpRequest>,
        response: ResponseRef,
        relative: PathBuf,
    ) -> Result<bool, HttpError> {
        let head = request.method == "HEAD";
        let (root, options, indexes) = (
            self.root.clone(),
            self.options.clone(),
            self.indexes.clone(),
        );
        let loaded = tokio::task::spawn_blocking(move || {
            load(&root, &relative, &options, &indexes, &request)
        })
        .await
        .map_err(|_| HttpError::Unknown("static asset worker failed".into()))?
        .map_err(HttpError::Unknown)?;
        match loaded {
            AssetResult::Missing => Ok(false),
            AssetResult::TooLarge => {
                Err(HttpError::new(413, "Static asset exceeds configured limit"))
            }
            AssetResult::RangeNotSatisfiable(size) => {
                self.adapter
                    .setHeader(&response, "content-range", &format!("bytes */{size}"))
                    .map_err(HttpError::Unknown)?;
                Err(HttpError::new(416, "Range not satisfiable"))
            }
            AssetResult::Found(asset) => {
                send(self.adapter.as_ref(), &response, asset, head, &self.options, self.headers.as_ref()).await?;
                Ok(true)
            }
        }
    }

    async fn transformed_index(
        &self,
        request: Arc<HttpRequest>,
        response: ResponseRef,
        transform: &TransformIndexHtml,
    ) -> Result<(), HttpError> {
        let root = self.root.clone();
        let limit = self.options.maxFileBytes;
        let input = tokio::task::spawn_blocking(move || read_index(&root, limit))
            .await
            .map_err(|_| HttpError::Unknown("static index worker failed".into()))??;
        let Some(input) = input else {
            return Ok(());
        };
        let head = request.method == "HEAD";
        let output = transform(input, request).await?;
        self.adapter
            .setHeader(&response, "content-type", "text/html; charset=utf-8")
            .map_err(HttpError::Unknown)?;
        self.adapter
            .setHeader(&response, "x-content-type-options", "nosniff")
            .map_err(HttpError::Unknown)?;
        self.adapter
            .setHeader(&response, "content-length", &output.len().to_string())
            .map_err(HttpError::Unknown)?;
        let body = (!head).then(|| Arc::new(HttpValue::String(output)) as _);
        self.adapter
            .reply(&response, body, Some(200))
            .map_err(HttpError::Unknown)
    }
}

fn read_index(root: &Path, limit: usize) -> Result<Option<String>, HttpError> {
    use std::io::Read;
    let path = match root.join("index.html").canonicalize() {
        Ok(path) if path.starts_with(root) && path.is_file() => path,
        Ok(_) => return Ok(None),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(HttpError::Unknown("static index lookup failed".into())),
    };
    let mut contents = String::new();
    File::open(path)
        .and_then(|file| {
            file.take((limit as u64).saturating_add(1))
                .read_to_string(&mut contents)
        })
        .map_err(|_| HttpError::Unknown("static index read failed".into()))?;
    if contents.len() > limit {
        return Err(HttpError::new(413, "Static asset exceeds configured limit"));
    }
    Ok(Some(contents))
}
