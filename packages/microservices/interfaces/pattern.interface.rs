use serde_json::Value;
pub type MsPatternMatch = regex::Regex;
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum MsFundamentalPattern {
    Text(String),
    Number(serde_json::Number),
}
#[derive(Clone, Debug)]
pub enum MsPattern {
    Literal(Value),
    Match(MsPatternMatch),
}
pub type MsObjectPattern = serde_json::Map<String, Value>;
impl MsPattern {
    pub fn matches(&self, route: &str) -> bool {
        match self {
            Self::Literal(v) => crate::transformPatternToRoute(v) == route,
            Self::Match(re) => re.is_match(route),
        }
    }
}
