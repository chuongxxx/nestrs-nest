use crate::{GatewayHandler, GatewayHook};
use std::collections::BTreeMap;
#[derive(Default, Clone)]
pub(crate) struct Namespace {
    pub(crate) messages: BTreeMap<String, GatewayHandler>,
    pub(crate) init: Vec<crate::OnGatewayInit>,
    pub(crate) clients: crate::interfaces::web_socket_server::Clients,
    pub(crate) connection: Vec<GatewayHook>,
    pub(crate) disconnect: Vec<GatewayHook>,
}
