//! Bounded upload storage with request-owned leases. Engines may receive complete
//! buffers or opt into a separate incremental streaming contract.
use super::{HttpRequest, HttpValue};
use crate::exceptions::base_exception_filter::HttpError;
use std::{
    any::Any,
    collections::BTreeMap,
    fs,
    future::Future,
    io::Write,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
};

#[derive(Clone, Debug)]
pub struct UploadMetadata {
    pub fieldName: String,
    pub originalName: String,
    pub contentType: String,
    pub size: u64,
}
/// Storage may attach arbitrary result metadata and an owned resource. It must
/// clean up incomplete writes on failure/cancellation and must not trust names
/// supplied by the client. Original request fields cannot be overridden.
pub struct UploadStorageResult {
    pub attributes: BTreeMap<String, HttpValue>,
    pub resource: Option<Arc<dyn Any + Send + Sync>>,
}
impl UploadStorageResult {
    pub fn memory(bytes: Vec<u8>) -> Self {
        Self {
            attributes: BTreeMap::from([("buffer".into(), HttpValue::Bytes(bytes))]),
            resource: None,
        }
    }
}
pub type UploadStoreFuture =
    Pin<Box<dyn Future<Output = Result<UploadStorageResult, HttpError>> + Send>>;
pub trait UploadStorage: Send + Sync + 'static {
    fn store(&self, metadata: UploadMetadata, bytes: Vec<u8>) -> UploadStoreFuture;
}
/// Select by the parsed request method/path and untrusted upload metadata;
/// return None for memory storage or an HttpError to reject the file. This runs
/// before route guards; do not commit permanent application data here.
pub type UploadStorageSelector = Arc<
    dyn Fn(&HttpRequest, &UploadMetadata) -> Result<Option<Arc<dyn UploadStorage>>, HttpError>
        + Send
        + Sync,
>;
/// An incremental upload owns partial data until finish succeeds. Dropping it
/// aborts the file; implementations must clean up after error or cancellation.
pub type UploadWriteFuture<'a> = Pin<Box<dyn Future<Output = Result<(), HttpError>> + Send + 'a>>;
pub type UploadBeginFuture =
    Pin<Box<dyn Future<Output = Result<Box<dyn UploadStream>, HttpError>> + Send>>;
pub trait UploadStream: Send + 'static {
    fn write(&mut self, chunk: bytes::Bytes) -> UploadWriteFuture<'_>;
    fn finish(self: Box<Self>) -> UploadStoreFuture;
}
pub trait StreamingUploadStorage: Send + Sync + 'static {
    /// At begin, metadata.size is zero: final length is not known yet.
    fn begin(&self, metadata: UploadMetadata) -> UploadBeginFuture;
}
/// Select an incremental engine from headers and file metadata before reading
/// the file body. Unlike UploadStorageSelector, the size is not yet known.
/// None delegates to the existing bounded memory/buffered storage policy.
pub type StreamingUploadStorageSelector = Arc<
    dyn Fn(
            &HttpRequest,
            &UploadMetadata,
        ) -> Result<Option<Arc<dyn StreamingUploadStorage>>, HttpError>
        + Send
        + Sync,
>;
#[derive(Clone)]
pub struct StoredUpload {
    pub metadata: UploadMetadata,
    pub value: HttpValue,
    resource: Option<Arc<dyn Any + Send + Sync>>,
}
impl StoredUpload {
    pub(crate) fn new(metadata: UploadMetadata, result: UploadStorageResult) -> Self {
        let mut fields = result.attributes;
        fields.extend([
            (
                "fieldname".into(),
                HttpValue::String(metadata.fieldName.clone()),
            ),
            (
                "originalname".into(),
                HttpValue::String(metadata.originalName.clone()),
            ),
            (
                "mimetype".into(),
                HttpValue::String(metadata.contentType.clone()),
            ),
            ("size".into(), HttpValue::from_u64(metadata.size)),
        ]);
        Self {
            metadata,
            value: HttpValue::Object(fields),
            resource: result.resource,
        }
    }
    /// Clone a typed resource lease. Keeping it alive intentionally extends the
    /// storage lifetime beyond the HTTP request (e.g. a job that consumes it).
    pub fn resource<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        self.resource.as_ref()?.clone().downcast::<T>().ok()
    }
}
#[derive(Clone, Default)]
pub struct StoredUploads(pub Vec<StoredUpload>);

/// Overlay produced by a route interceptor after guards, before parameter pipes.
pub struct MultipartFields {
    pub body: HttpValue,
    pub file: Option<HttpValue>,
    pub files: Option<HttpValue>,
}
impl StoredUploads {
    pub fn fromRequest(request: &HttpRequest) -> Option<Arc<Self>> {
        request.extensions.get::<Self>()
    }
    pub fn field<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a StoredUpload> + 'a {
        self.0.iter().filter(move |v| v.metadata.fieldName == name)
    }
}
fn random_name() -> Result<String, String> {
    let mut random = [0u8; 24];
    getrandom::fill(&mut random).map_err(|_| "upload entropy unavailable")?;
    Ok(random.iter().map(|b| format!("{b:02x}")).collect())
}
struct UploadDirectory(PathBuf);
impl Drop for UploadDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.0);
    }
}
/// Disk spool with request-owned leases. Use a trusted directory with suitable
/// OS permissions/ACLs; the application decides whether/how to persist files.
#[derive(Clone)]
pub struct TemporaryUploadStorage {
    directory: Arc<UploadDirectory>,
}
impl TemporaryUploadStorage {
    pub fn new(root: impl AsRef<Path>) -> Result<Self, String> {
        let root = root
            .as_ref()
            .canonicalize()
            .map_err(|_| "upload root unavailable")?;
        if !root.is_dir() {
            return Err("upload root is not a directory".into());
        }
        for _ in 0..8 {
            let path = root.join(format!("nest-upload-{}", random_name()?));
            let builder = fs::DirBuilder::new();
            #[cfg(unix)]
            let builder = {
                use std::os::unix::fs::DirBuilderExt;
                let mut builder = builder;
                builder.mode(0o700);
                builder
            };
            match builder.create(&path) {
                Ok(()) => {
                    return Ok(Self {
                        directory: Arc::new(UploadDirectory(path)),
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => return Err("cannot create private upload directory".into()),
            }
        }
        Err("cannot allocate unique upload directory".into())
    }
}
pub struct TemporaryUploadFile {
    path: PathBuf,
    _directory: Arc<UploadDirectory>,
}
impl TemporaryUploadFile {
    pub fn path(&self) -> &Path {
        &self.path
    }
}
impl Drop for TemporaryUploadFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}
// The worker owns both the file handle and its lease. Field order ensures that
// the file is closed before removal on Windows, including abandoned workers.
struct PendingFile {
    file: fs::File,
    lease: Arc<TemporaryUploadFile>,
    name: String,
}
impl PendingFile {
    fn open(directory: Arc<UploadDirectory>) -> Result<Self, HttpError> {
        for _ in 0..8 {
            let name = random_name().map_err(HttpError::Unknown)?;
            let path = directory.0.join(&name);
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            match options.open(&path) {
                Ok(file) => {
                    return Ok(Self {
                        file,
                        lease: Arc::new(TemporaryUploadFile {
                            path,
                            _directory: directory,
                        }),
                        name,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => return Err(HttpError::Unknown("upload storage open failed".into())),
            }
        }
        Err(HttpError::Unknown("cannot allocate upload file".into()))
    }
    fn write(&mut self, bytes: &[u8]) -> Result<(), HttpError> {
        self.file
            .write_all(bytes)
            .map_err(|_| HttpError::Unknown("upload storage write failed".into()))
    }
    fn finish(mut self) -> Result<UploadStorageResult, HttpError> {
        self.file
            .flush()
            .map_err(|_| HttpError::Unknown("upload storage flush failed".into()))?;
        let Self { file, lease, name } = self;
        drop(file);
        Ok(UploadStorageResult {
            attributes: BTreeMap::from([
                ("filename".into(), HttpValue::String(name)),
                (
                    "path".into(),
                    HttpValue::String(lease.path.to_string_lossy().into_owned()),
                ),
            ]),
            resource: Some(lease),
        })
    }
}
struct TemporaryUploadStream(Option<PendingFile>);
impl UploadStream for TemporaryUploadStream {
    fn write(&mut self, chunk: bytes::Bytes) -> UploadWriteFuture<'_> {
        Box::pin(async move {
            let mut pending = self
                .0
                .take()
                .ok_or_else(|| HttpError::Unknown("upload is closed".into()))?;
            // Move ownership into the worker. On cancellation its result is
            // discarded, closing/removing the file after the last write.
            self.0 = Some(
                tokio::task::spawn_blocking(move || {
                    pending.write(&chunk)?;
                    Ok::<_, HttpError>(pending)
                })
                .await
                .map_err(|_| HttpError::Unknown("upload storage worker failed".into()))??,
            );
            Ok(())
        })
    }
    fn finish(mut self: Box<Self>) -> UploadStoreFuture {
        Box::pin(async move {
            let pending = self
                .0
                .take()
                .ok_or_else(|| HttpError::Unknown("upload is closed".into()))?;
            tokio::task::spawn_blocking(move || pending.finish())
                .await
                .map_err(|_| HttpError::Unknown("upload storage worker failed".into()))?
        })
    }
}
impl StreamingUploadStorage for TemporaryUploadStorage {
    fn begin(&self, _metadata: UploadMetadata) -> UploadBeginFuture {
        let directory = self.directory.clone();
        Box::pin(async move {
            let pending = tokio::task::spawn_blocking(move || PendingFile::open(directory))
                .await
                .map_err(|_| HttpError::Unknown("upload storage worker failed".into()))??;
            Ok(Box::new(TemporaryUploadStream(Some(pending))) as Box<dyn UploadStream>)
        })
    }
}
impl UploadStorage for TemporaryUploadStorage {
    fn store(&self, _metadata: UploadMetadata, bytes: Vec<u8>) -> UploadStoreFuture {
        let directory = self.directory.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut pending = PendingFile::open(directory)?;
                pending.write(&bytes)?;
                pending.finish()
            })
            .await
            .map_err(|_| HttpError::Unknown("upload storage worker failed".into()))?
        })
    }
}
