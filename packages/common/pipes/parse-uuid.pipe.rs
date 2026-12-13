use super::{PipeOptions, native_pipe::http_value_pipe};
use crate::{HttpError, HttpValue};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UUIDVersion {
    #[default]
    All,
    V1,
    V2,
    V3,
    V4,
    V5,
    V6,
    V7,
    V8,
    Nil,
    Max,
}
impl UUIDVersion {
    fn matches(self, uuid: uuid::Uuid) -> bool {
        let version = uuid.get_version_num();
        let rfc = uuid.get_variant() == uuid::Variant::RFC4122;
        match self {
            Self::All => uuid.is_nil() || uuid.is_max() || (rfc && (1..=8).contains(&version)),
            Self::Nil => uuid.is_nil(),
            Self::Max => uuid.is_max(),
            version_type => rfc && version == version_type as usize,
        }
    }

    fn label(self) -> String {
        match self {
            Self::All => "".into(),
            Self::Nil => " nil".into(),
            Self::Max => " max".into(),
            version => format!(" v {}", version as u8),
        }
    }
}

#[derive(Clone, Default)]
pub struct ParseUUIDPipeOptions {
    pub version: UUIDVersion,
    pub pipe: PipeOptions,
}
#[derive(Clone, Default)]
pub struct ParseUUIDPipe {
    version: UUIDVersion,
    options: PipeOptions,
}
impl ParseUUIDPipe {
    pub fn new(options: ParseUUIDPipeOptions) -> Self {
        Self {
            version: options.version,
            options: options.pipe,
        }
    }
    pub fn transform(&self, value: &HttpValue) -> Result<HttpValue, HttpError> {
        if self.options.optionalNull(value) {
            return Ok(value.clone());
        }
        if self.isUUID(value, self.version)? {
            return Ok(value.clone());
        }
        Err(self.options.error(format!(
            "Validation failed (uuid{} is expected)",
            self.version.label()
        )))
    }
    pub fn isUUID(&self, value: &HttpValue, version: UUIDVersion) -> Result<bool, HttpError> {
        let HttpValue::String(text) = value else {
            return Err(self
                .options
                .error("The value passed as UUID is not a string"));
        };
        Ok(text.len() == 36 && uuid::Uuid::parse_str(text).is_ok_and(|uuid| version.matches(uuid)))
    }
}
http_value_pipe!(ParseUUIDPipe, "The value passed as UUID is not a string");
