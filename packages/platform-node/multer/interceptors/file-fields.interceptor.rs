use super::super::{Mode, NestInterceptor, interceptor};
pub fn FileFieldsInterceptor(
    fields: impl IntoIterator<Item = (String, Option<usize>)>,
) -> NestInterceptor {
    interceptor(Mode::Fields(fields.into_iter().collect()))
}

pub fn FileFieldsInterceptorWithOptions(
    fields: impl IntoIterator<Item = (String, Option<usize>)>,
    options: super::super::MulterModuleOptions,
) -> NestInterceptor {
    super::super::with_options(Mode::Fields(fields.into_iter().collect()), options)
}
