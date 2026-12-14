use crate::RpcParamtype;
use nest_common::contracts::{
    instance::Instance, parameter_metadata::ParamMetadata, pipe::PipeTransform,
};
use serde_json::Value;
use std::{any::TypeId, sync::Arc};
pub fn createRpcParamDecorator(kind: RpcParamtype, index: usize) -> ParamMetadata {
    createPipesRpcParamDecorator(kind, index, None, vec![])
}
pub fn createPipesRpcParamDecorator(
    kind: RpcParamtype,
    index: usize,
    data: Option<String>,
    pipes: Vec<PipeTransform>,
) -> ParamMetadata {
    let pos = match kind {
        RpcParamtype::PAYLOAD => 0,
        RpcParamtype::CONTEXT => 1,
        RpcParamtype::GRPC_CALL => 2,
    };
    let key = data.clone();
    ParamMetadata {
        index,
        kind: kind.kind(),
        metatype: match kind {
            RpcParamtype::PAYLOAD => Some(TypeId::of::<Value>()),
            RpcParamtype::CONTEXT => Some(TypeId::of::<crate::RpcContext>()),
            _ => None,
        },
        data,
        schema: None,
        pipes,
        factory: Some(Arc::new(move |_, ctx| {
            let key = key.clone();
            Box::pin(async move {
                let value = ctx
                    .getArgByIndex(pos)
                    .cloned()
                    .ok_or_else(|| format!("Missing RPC argument {pos}"))?;
                if let Some(key) = key {
                    let item = value
                        .downcast_ref::<Value>()
                        .and_then(|v| v.get(key))
                        .cloned()
                        .unwrap_or_default();
                    Ok(Arc::new(item) as Instance)
                } else {
                    Ok(value)
                }
            })
        })),
    }
}
