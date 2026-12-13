use crate::contracts::exception_filter::ExceptionFilterMetadata;

pub fn UseFilters(current: &mut Vec<ExceptionFilterMetadata>, entries: impl IntoIterator<Item = ExceptionFilterMetadata>) {
    crate::utils::extend_metadata::extendArrayMetadata(current, entries);
}
