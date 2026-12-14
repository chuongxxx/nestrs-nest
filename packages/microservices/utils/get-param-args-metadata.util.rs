use nest_common::contracts::parameter_metadata::ParamMetadata;
use std::{collections::BTreeMap, sync::Arc};
pub type RpcArgs = BTreeMap<String, Arc<ParamMetadata>>;
pub fn getParamArgsMetadata(args: &RpcArgs, inherited: &RpcArgs, index: usize) -> RpcArgs {
    args.iter()
        .filter(|(key, arg)| {
            arg.index != index
                || !inherited
                    .get(*key)
                    .is_some_and(|parent| Arc::ptr_eq(parent, arg))
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}
