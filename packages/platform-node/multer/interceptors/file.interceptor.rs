use super::super::{Mode, NestInterceptor, interceptor};
pub fn FileInterceptor(field: impl Into<String>) -> NestInterceptor {
    interceptor(Mode::Single(field.into()))
}

pub fn FileInterceptorWithOptions(
    field: impl Into<String>,
    options: super::super::MulterModuleOptions,
) -> NestInterceptor {
    super::super::with_options(Mode::Single(field.into()), options)
}
