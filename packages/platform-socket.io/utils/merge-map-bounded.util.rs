use nest_websockets::merge_map_bounded::MergeMapBounded;
use tokio::sync::mpsc;
/// Leave waiting messages in the bounded channel until a handler can start.
pub async fn next<T>(jobs: &mut MergeMapBounded, messages: &mut mpsc::Receiver<T>) -> Option<T> {
    jobs.ready().await;
    messages.recv().await
}
pub fn enqueue<T>(sender: &mpsc::Sender<T>, item: T, on_overflow: impl FnOnce()) {
    if sender.try_send(item).is_err() {
        on_overflow();
    }
}
