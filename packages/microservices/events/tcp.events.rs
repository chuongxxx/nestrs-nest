#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TcpStatus {
    #[serde(rename = "disconnected")]
    DISCONNECTED,
    #[serde(rename = "connected")]
    CONNECTED,
}
impl TcpStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DISCONNECTED => "disconnected",
            Self::CONNECTED => "connected",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TcpEventsMap {
    #[serde(rename = "error")]
    ERROR,
    #[serde(rename = "connect")]
    CONNECT,
    #[serde(rename = "end")]
    END,
    #[serde(rename = "close")]
    CLOSE,
    #[serde(rename = "timeout")]
    TIMEOUT,
    #[serde(rename = "drain")]
    DRAIN,
    #[serde(rename = "lookup")]
    LOOKUP,
    #[serde(rename = "listening")]
    LISTENING,
}
impl TcpEventsMap {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ERROR => "error",
            Self::CONNECT => "connect",
            Self::END => "end",
            Self::CLOSE => "close",
            Self::TIMEOUT => "timeout",
            Self::DRAIN => "drain",
            Self::LOOKUP => "lookup",
            Self::LISTENING => "listening",
        }
    }
}
pub type TcpEvents<T = ()> = super::TransportEvent<TcpEventsMap, T>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TcpLookup {
    pub error: Option<String>,
    pub address: Option<std::net::IpAddr>,
    pub family: Option<u8>,
    pub host: String,
}
