use super::super::{Mode, NestInterceptor, interceptor};
pub fn FilesInterceptor(field: impl Into<String>, max: Option<usize>) -> NestInterceptor {
    interceptor(Mode::Many(field.into(), max))
}

pub fn FilesInterceptorWithOptions(
    field: impl Into<String>,
    max: Option<usize>,
    options: super::super::MulterModuleOptions,
) -> NestInterceptor {
    super::super::with_options(Mode::Many(field.into(), max), options)
}
