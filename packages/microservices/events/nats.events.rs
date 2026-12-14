#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum NatsStatus {
    #[serde(rename = "disconnected")]
    DISCONNECTED,
    #[serde(rename = "reconnecting")]
    RECONNECTING,
    #[serde(rename = "connected")]
    CONNECTED,
}
impl NatsStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DISCONNECTED => "disconnected",
            Self::RECONNECTING => "reconnecting",
            Self::CONNECTED => "connected",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum NatsEventsMap {
    #[serde(rename = "disconnect")]
    DISCONNECT,
    #[serde(rename = "reconnect")]
    RECONNECT,
    #[serde(rename = "update")]
    UPDATE,
}
impl NatsEventsMap {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DISCONNECT => "disconnect",
            Self::RECONNECT => "reconnect",
            Self::UPDATE => "update",
        }
    }
}
pub type NatsEvents<T = ()> = super::TransportEvent<NatsEventsMap, T>;
