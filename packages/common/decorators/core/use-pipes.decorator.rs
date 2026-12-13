use crate::contracts::pipe::PipeTransform;

pub fn UsePipes(current: &mut Vec<PipeTransform>, entries: impl IntoIterator<Item = PipeTransform>) {
    crate::utils::extend_metadata::extendArrayMetadata(current, entries);
}
