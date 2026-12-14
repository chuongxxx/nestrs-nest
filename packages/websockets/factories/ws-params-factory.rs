use nest_common::{
    contracts::parameter_metadata::ParamMetadata, enums::route_paramtypes::RouteParamtypes,
};
use serde_json::Value;
use std::{any::TypeId, sync::Arc};
pub struct WsParamsFactory;
impl WsParamsFactory {
    pub fn exchangeKeyForValue(
        kind: crate::WsParamtype,
        key: Option<&str>,
        args: &[nest_core::injector::instance_wrapper::Instance],
    ) -> Option<nest_core::injector::instance_wrapper::Instance> {
        let value = args.get(crate::utils::argumentIndex(kind))?;
        if kind == crate::WsParamtype::PAYLOAD
            && let Some(key) = key
        {
            return Some(Arc::new(crate::MessageBody(value.downcast_ref()?, key)));
        }
        Some(value.clone())
    }
    pub fn payload() -> ParamMetadata {
        ParamMetadata {
            index: crate::utils::argumentIndex(crate::WsParamtype::PAYLOAD),
            kind: RouteParamtypes::Body,
            metatype: Some(TypeId::of::<Value>()),
            data: None,
            schema: None,
            pipes: vec![],
            factory: Some(Arc::new(|_, ctx| {
                Box::pin(async move {
                    Self::exchangeKeyForValue(crate::WsParamtype::PAYLOAD, None, ctx.getArgs())
                        .ok_or_else(|| "Missing transport payload".to_string())
                })
            })),
        }
    }
}
