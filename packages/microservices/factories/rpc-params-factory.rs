use nest_common::{
    contracts::parameter_metadata::ParamMetadata, enums::route_paramtypes::RouteParamtypes,
};
use serde_json::Value;
use std::{any::TypeId, sync::Arc};
pub struct RpcParamsFactory;
impl RpcParamsFactory {
    pub fn payload() -> ParamMetadata {
        ParamMetadata {
            index: 0,
            kind: RouteParamtypes::Body,
            metatype: Some(TypeId::of::<Value>()),
            data: None,
            schema: None,
            pipes: vec![],
            factory: Some(Arc::new(|_, ctx| {
                Box::pin(async move {
                    ctx.getArgByIndex(0)
                        .cloned()
                        .ok_or_else(|| "Missing transport payload".to_string())
                })
            })),
        }
    }
}
