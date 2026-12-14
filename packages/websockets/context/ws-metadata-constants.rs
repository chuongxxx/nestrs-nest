use crate::WsParamtype;
pub const DEFAULT_CALLBACK_METADATA: [(WsParamtype, usize); 3] = [
    (WsParamtype::SOCKET, 0),
    (WsParamtype::PAYLOAD, 1),
    (WsParamtype::ACK, 2),
];
