use nest_common::contracts::parameter_metadata::ParamsMetadata;
/// An explicit parameter replaces an inherited parameter at the same index.
pub fn getParamArgsMetadata(mut inherited: ParamsMetadata, own: ParamsMetadata) -> ParamsMetadata {
    inherited.extend(own);
    inherited
}
