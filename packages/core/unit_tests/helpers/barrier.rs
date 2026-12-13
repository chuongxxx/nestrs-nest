use crate::helpers::barrier::Barrier;
use crate::unit_tests::support::executor::{assert_pending, block_on};
use std::{sync::Arc, thread};
#[test]
fn zero_is_ready() {
    block_on(Barrier::new(0).wait());
}
#[test]
fn below_target_pending() {
    let b = Barrier::new(3);
    b.signal();
    b.signal();
    assert_pending(b.wait());
}
#[test]
fn over_signal_ready() {
    let b = Barrier::new(2);
    for _ in 0..7 {
        b.signal();
    }
    block_on(b.wait());
}
#[test]
fn wakes_all_waiting_threads() {
    let b = Arc::new(Barrier::new(8));
    thread::scope(|s| {
        for _ in 0..8 {
            let b = b.clone();
            s.spawn(move || block_on(b.signalAndWait()));
        }
    });
    block_on(b.wait());
}
#[test]
fn single_participant() {
    block_on(Barrier::new(1).signalAndWait());
}
#[test]
fn concurrent_wait_without_signal() {
    let b = Barrier::new(1);
    thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| block_on(b.wait()));
        }
        b.signal();
    });
}

#[test]
fn cancelled_barrier_waiter_releases_waker_and_does_not_cancel_other_waiters() {
    use std::{
        future::Future,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Wake, Waker},
    };
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let b = Barrier::new(1);
    let counter = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut context = Context::from_waker(&waker);
    let baseline = Arc::strong_count(&counter);
    let mut survivor = Box::pin(b.wait());
    assert!(survivor.as_mut().poll(&mut context).is_pending());
    for _ in 0..100 {
        let mut cancelled = Box::pin(b.wait());
        assert!(cancelled.as_mut().poll(&mut context).is_pending());
        drop(cancelled);
        assert_eq!(Arc::strong_count(&counter), baseline + 1);
    }
    b.signal();
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert!(survivor.as_mut().poll(&mut context).is_ready());
    assert_eq!(Arc::strong_count(&counter), baseline);
}

#[test]
fn all_barrier_waiters_are_notified_even_if_one_executor_panics() {
    use std::{
        future::Future,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Wake, Waker},
    };
    struct FirstPanics(AtomicUsize);
    impl Wake for FirstPanics {
        fn wake(self: Arc<Self>) {
            assert_ne!(self.0.fetch_add(1, Ordering::SeqCst), 0);
        }
    }
    let barrier = Barrier::new(2);
    let counter = Arc::new(FirstPanics(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut tasks: Vec<_> = (0..8).map(|_| Box::pin(barrier.wait())).collect();
    for task in &mut tasks {
        assert!(task.as_mut().poll(&mut cx).is_pending());
    }
    barrier.signal();
    assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    block_on(barrier.signalAndWait());
    assert_eq!(counter.0.load(Ordering::SeqCst), tasks.len());
    for task in &mut tasks {
        assert!(task.as_mut().poll(&mut cx).is_ready());
    }
}
