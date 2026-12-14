#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MqttStatus {
    #[serde(rename = "disconnected")]
    DISCONNECTED,
    #[serde(rename = "reconnecting")]
    RECONNECTING,
    #[serde(rename = "connected")]
    CONNECTED,
    #[serde(rename = "closed")]
    CLOSED,
}
impl MqttStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DISCONNECTED => "disconnected",
            Self::RECONNECTING => "reconnecting",
            Self::CONNECTED => "connected",
            Self::CLOSED => "closed",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MqttEventsMap {
    #[serde(rename = "connect")]
    CONNECT,
    #[serde(rename = "reconnect")]
    RECONNECT,
    #[serde(rename = "disconnect")]
    DISCONNECT,
    #[serde(rename = "close")]
    CLOSE,
    #[serde(rename = "offline")]
    OFFLINE,
    #[serde(rename = "end")]
    END,
    #[serde(rename = "error")]
    ERROR,
    #[serde(rename = "packetreceive")]
    PACKETRECEIVE,
    #[serde(rename = "packetsend")]
    PACKETSEND,
}
impl MqttEventsMap {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CONNECT => "connect",
            Self::RECONNECT => "reconnect",
            Self::DISCONNECT => "disconnect",
            Self::CLOSE => "close",
            Self::OFFLINE => "offline",
            Self::END => "end",
            Self::ERROR => "error",
            Self::PACKETRECEIVE => "packetreceive",
            Self::PACKETSEND => "packetsend",
        }
    }
}
pub type MqttEvents<T = ()> = super::TransportEvent<MqttEventsMap, T>;
