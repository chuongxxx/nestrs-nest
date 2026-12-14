#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WsParamtype {
    SOCKET = 0,
    PAYLOAD = 3,
    ACK = 13,
}
