use crate::contracts::guard::Guard;

pub fn UseGuards(current: &mut Vec<Guard>, entries: impl IntoIterator<Item = Guard>) {
    crate::utils::extend_metadata::extendArrayMetadata(current, entries);
}
