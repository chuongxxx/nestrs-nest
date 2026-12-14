#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum PatternMetadata {
    Text(String),
    Object(serde_json::Map<String, serde_json::Value>),
}
impl From<PatternMetadata> for serde_json::Value {
    fn from(value: PatternMetadata) -> Self {
        match value {
            PatternMetadata::Text(s) => s.into(),
            PatternMetadata::Object(map) => Self::Object(map),
        }
    }
}
