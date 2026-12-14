use nest_common::enums::route_paramtypes::RouteParamtypes;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(non_camel_case_types)]
pub enum RpcParamtype {
    PAYLOAD,
    CONTEXT,
    GRPC_CALL,
}
impl RpcParamtype {
    pub const fn kind(self) -> RouteParamtypes {
        match self {
            Self::PAYLOAD => RouteParamtypes::Body,
            Self::CONTEXT => RouteParamtypes::Headers,
            Self::GRPC_CALL => RouteParamtypes::Files,
        }
    }
}
