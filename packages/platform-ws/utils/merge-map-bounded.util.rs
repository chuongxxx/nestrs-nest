use futures_util::{Stream, StreamExt};
use nest_websockets::merge_map_bounded::MergeMapBounded;
/// Stop pulling frames until a handler slot is free.
pub async fn next<S: Stream + Unpin>(
    jobs: &mut MergeMapBounded,
    source: &mut S,
) -> Option<S::Item> {
    jobs.ready().await;
    source.next().await
}
