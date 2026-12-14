#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RmqStatus {
    #[serde(rename = "disconnected")]
    DISCONNECTED,
    #[serde(rename = "connected")]
    CONNECTED,
    #[serde(rename = "blocked")]
    BLOCKED,
    #[serde(rename = "unblocked")]
    UNBLOCKED,
}
impl RmqStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DISCONNECTED => "disconnected",
            Self::CONNECTED => "connected",
            Self::BLOCKED => "blocked",
            Self::UNBLOCKED => "unblocked",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RmqEventsMap {
    #[serde(rename = "error")]
    ERROR,
    #[serde(rename = "disconnect")]
    DISCONNECT,
    #[serde(rename = "connect")]
    CONNECT,
    #[serde(rename = "blocked")]
    BLOCKED,
    #[serde(rename = "unblocked")]
    UNBLOCKED,
}
impl RmqEventsMap {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ERROR => "error",
            Self::DISCONNECT => "disconnect",
            Self::CONNECT => "connect",
            Self::BLOCKED => "blocked",
            Self::UNBLOCKED => "unblocked",
        }
    }
}
pub type RmqEvents<T = ()> = super::TransportEvent<RmqEventsMap, T>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RmqBlockedEvent {
    pub reason: String,
}
