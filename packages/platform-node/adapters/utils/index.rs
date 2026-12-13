#[path = "get-media-type-version.util.rs"]
pub mod get_media_type_version;
#[path = "hostname.util.rs"]
pub mod hostname;
pub use get_media_type_version::getMediaTypeVersion;
pub use hostname::getHostname;
#[path = "on-response-close.util.rs"]
mod response_close;
#[path = "set-text-content-type.util.rs"]
mod text_type;
pub use response_close::onResponseClose;
pub use text_type::setTextContentType;
#[path = "to-writable-chunks.util.rs"]
mod writable_chunks;
pub use writable_chunks::toWritableChunks;
