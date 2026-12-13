use super::super::{Mode, NestInterceptor, interceptor};
pub fn AnyFilesInterceptor() -> NestInterceptor {
    interceptor(Mode::Any)
}

pub fn AnyFilesInterceptorWithOptions(
    options: super::super::MulterModuleOptions,
) -> NestInterceptor {
    super::super::with_options(Mode::Any, options)
}
