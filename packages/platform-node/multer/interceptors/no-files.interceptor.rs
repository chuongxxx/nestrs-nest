use super::super::{Mode, NestInterceptor, interceptor};
pub fn NoFilesInterceptor() -> NestInterceptor {
    interceptor(Mode::None)
}

pub fn NoFilesInterceptorWithOptions(
    options: super::super::MulterModuleOptions,
) -> NestInterceptor {
    super::super::with_options(Mode::None, options)
}
