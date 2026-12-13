use crate::{MetadataValue, NativeMetadataEntry};

impl AsRef<str> for NativeMetadataEntry {
    fn as_ref(&self) -> &str { &self.key }
}

impl NativeMetadataEntry {
    pub fn forMethod(mut self, method: impl Into<String>) -> Self {
        self.method = Some(method.into());
        self
    }
}

pub fn SetMetadata(key: impl Into<String>, value: impl Into<MetadataValue>) -> NativeMetadataEntry {
    NativeMetadataEntry {
        key: key.into(),
        method: None,
        value: value.into(),
    }
}
