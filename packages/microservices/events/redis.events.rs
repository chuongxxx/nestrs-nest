#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RedisStatus {
    #[serde(rename = "disconnected")]
    DISCONNECTED,
    #[serde(rename = "reconnecting")]
    RECONNECTING,
    #[serde(rename = "connected")]
    CONNECTED,
}
impl RedisStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DISCONNECTED => "disconnected",
            Self::RECONNECTING => "reconnecting",
            Self::CONNECTED => "connected",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RedisEventsMap {
    #[serde(rename = "connect")]
    CONNECT,
    #[serde(rename = "ready")]
    READY,
    #[serde(rename = "error")]
    ERROR,
    #[serde(rename = "close")]
    CLOSE,
    #[serde(rename = "reconnecting")]
    RECONNECTING,
    #[serde(rename = "end")]
    END,
    #[serde(rename = "warning")]
    WARNING,
}
impl RedisEventsMap {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CONNECT => "connect",
            Self::READY => "ready",
            Self::ERROR => "error",
            Self::CLOSE => "close",
            Self::RECONNECTING => "reconnecting",
            Self::END => "end",
            Self::WARNING => "warning",
        }
    }
}
pub type RedisEvents<T = ()> = super::TransportEvent<RedisEventsMap, T>;
