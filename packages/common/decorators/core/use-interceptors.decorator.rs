use crate::contracts::interceptor::NestInterceptor;

pub fn UseInterceptors(current: &mut Vec<NestInterceptor>, entries: impl IntoIterator<Item = NestInterceptor>) {
    crate::utils::extend_metadata::extendArrayMetadata(current, entries);
}
