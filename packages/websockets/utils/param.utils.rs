use crate::{WsParamtype, ws_metadata_constants::DEFAULT_CALLBACK_METADATA};
pub fn argumentIndex(kind: WsParamtype) -> usize {
    DEFAULT_CALLBACK_METADATA
        .iter()
        .find(|(k, _)| *k == kind)
        .expect("known websocket parameter")
        .1
}
