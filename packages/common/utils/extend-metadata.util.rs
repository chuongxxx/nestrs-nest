use crate::contracts::parameter_metadata::ParamsMetadata;
pub trait ParamArgsMetadata {
    type Parameter;
    fn paramArgsMetadata(&self) -> &[Self::Parameter];
}
pub fn extendArrayMetadata<T>(previous: &mut Vec<T>, metadata: impl IntoIterator<Item = T>) {
    previous.extend(metadata);
}
pub fn paramArgsSlice<T: ParamArgsMetadata>(metadata: &T) -> &[T::Parameter] {
    metadata.paramArgsMetadata()
}
/// Owned descriptors are keyed by parameter index. A local entry takes
/// precedence even if the parent also supplied that same index.
pub fn getParamArgsMetadata(
    inherited: &ParamsMetadata,
    own: &ParamsMetadata,
    replacing: usize,
) -> ParamsMetadata {
    let mut args = inherited.clone();
    args.remove(&replacing);
    args.extend(own.clone());
    args
}
pub fn extendParamMetadata(metadata: &mut ParamsMetadata, extra: ParamsMetadata) {
    metadata.extend(extra);
}
