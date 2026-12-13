use nest_core::{
    HttpError,
    adapters::{HttpRequest, UploadMetadata, UploadStorageSelector},
};
use std::sync::Arc;

pub type RemoveFile = Arc<dyn Fn(&nest_core::adapters::upload_storage::StoredUpload) + Send + Sync>;
pub type FileFilter =
    Arc<dyn Fn(&HttpRequest, &UploadMetadata) -> Result<bool, HttpError> + Send + Sync>;
#[derive(Clone, Default, Debug)]
pub struct MulterLimits {
    pub parts: Option<usize>,
    pub files: Option<usize>,
    pub fileSize: Option<usize>,
    pub fieldSize: Option<usize>,
}
#[derive(Clone, Default)]
pub struct MulterModuleOptions {
    pub limits: MulterLimits,
    pub fileFilter: Option<FileFilter>,
    pub storage: Option<UploadStorageSelector>,
    pub removeFile: Option<RemoveFile>,
}
