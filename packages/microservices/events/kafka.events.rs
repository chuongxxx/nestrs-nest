#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum KafkaStatus {
    #[serde(rename = "disconnected")]
    DISCONNECTED,
    #[serde(rename = "connected")]
    CONNECTED,
    #[serde(rename = "crashed")]
    CRASHED,
    #[serde(rename = "stopped")]
    STOPPED,
    #[serde(rename = "rebalancing")]
    REBALANCING,
}
impl KafkaStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DISCONNECTED => "disconnected",
            Self::CONNECTED => "connected",
            Self::CRASHED => "crashed",
            Self::STOPPED => "stopped",
            Self::REBALANCING => "rebalancing",
        }
    }
}
