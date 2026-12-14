use std::future::Future;
use tokio::task::JoinSet;

/// Per-connection admission. The transport owns the waiting queue, so a
/// bounded channel or a paused socket is the only source of queued work.
pub struct MergeMapBounded {
    tasks: JoinSet<()>,
    limit: usize,
}
impl MergeMapBounded {
    pub fn new(limit: usize) -> Self {
        assert!(limit > 0);
        Self {
            tasks: JoinSet::new(),
            limit,
        }
    }
    pub async fn ready(&mut self) {
        while self.tasks.try_join_next().is_some() {}
        if self.tasks.len() >= self.limit {
            self.tasks.join_next().await;
        }
    }
    pub async fn spawn(&mut self, task: impl Future<Output = ()> + Send + 'static) {
        self.ready().await;
        self.tasks.spawn(task);
    }
    pub async fn drain(&mut self) {
        while self.tasks.join_next().await.is_some() {}
    }
    pub async fn shutdown(&mut self) {
        self.tasks.shutdown().await;
    }
}
