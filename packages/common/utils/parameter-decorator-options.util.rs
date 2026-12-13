use crate::contracts::pipe::PipeTransform;

#[derive(Clone, Default)]
pub struct ParameterDecoratorOptions<T = String> {
    pub data: Option<T>,
    pub schema: Option<crate::Instance>,
    pub pipes: Option<Vec<PipeTransform>>,
}
pub fn isPipeLike(value: &crate::Instance) -> bool {
    value.is::<PipeTransform>() || value.is::<std::sync::Arc<dyn crate::PipeTransformClass>>()
}
pub fn isParameterDecoratorOptionsFor<T: Send + Sync + 'static>(value: &crate::Instance) -> bool {
    !isPipeLike(value) && value.downcast_ref::<ParameterDecoratorOptions<T>>()
        .is_some_and(|options| options.schema.is_some() || options.pipes.is_some())
}
pub fn isParameterDecoratorOptions(value: &crate::Instance) -> bool {
    isParameterDecoratorOptionsFor::<String>(value)
}
