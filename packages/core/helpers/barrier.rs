use std::{
    collections::HashMap,
    future::poll_fn,
    sync::Mutex,
    task::{Poll, Waker},
};

#[derive(Default)]
struct State {
    currentCount: usize,
    next_waiter: u64,
    waiters: HashMap<u64, Waker>,
}
/// One-shot asynchronous barrier. It can be signalled by any thread.
/// Zero participants means the barrier is already open.
pub struct Barrier {
    targetCount: usize,
    state: Mutex<State>,
}
/// A waiter owns its registration, including when the future is cancelled.
struct Registration<'a> {
    barrier: &'a Barrier,
    id: Option<u64>,
}
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            let removed = self.barrier.state.lock().unwrap().waiters.remove(&id);
            drop(removed);
        }
    }
}
impl Barrier {
    pub fn new(targetCount: usize) -> Self {
        Self {
            targetCount,
            state: Mutex::new(State::default()),
        }
    }
    pub fn signal(&self) {
        let waiters = {
            let mut state = self.state.lock().unwrap();
            state.currentCount = state.currentCount.saturating_add(1);
            if state.currentCount >= self.targetCount {
                std::mem::take(&mut state.waiters)
            } else {
                HashMap::new()
            }
        };
        for (_, waiter) in waiters {
            // A faulty executor must not strand the other participants.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| waiter.wake()));
        }
    }
    pub async fn wait(&self) {
        let mut registration = Registration {
            barrier: self,
            id: None,
        };
        poll_fn(|cx| {
            // User-provided waker clone/drop must not run under the barrier lock.
            let waker = cx.waker().clone();
            let mut state = self.state.lock().unwrap();
            if state.currentCount >= self.targetCount {
                return Poll::Ready(());
            }
            let id = *registration.id.get_or_insert_with(|| {
                let id = state.next_waiter;
                state.next_waiter = id.checked_add(1).expect("barrier waiter id exhausted");
                id
            });
            let previous = state.waiters.insert(id, waker);
            drop(state);
            drop(previous);
            Poll::Pending
        })
        .await
    }
    pub async fn signalAndWait(&self) {
        self.signal();
        self.wait().await;
    }
}
