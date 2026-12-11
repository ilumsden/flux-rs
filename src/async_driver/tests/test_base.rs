use std::future::Future;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::task::{Context, Poll, Wake, Waker};

use crate::async_driver::ShutdownToken;

struct Counter(AtomicUsize);
impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn cancellation_wakes_all_registered_waiters<T: ShutdownToken>(token: T) {
    let first = Arc::new(Counter(AtomicUsize::new(0)));
    let second = Arc::new(Counter(AtomicUsize::new(0)));
    let waker1 = Waker::from(first.clone());
    let waker2 = Waker::from(second.clone());
    let mut wait1 = std::pin::pin!(token.cancelled());
    let mut wait2 = std::pin::pin!(token.cancelled());
    assert!(matches!(
        wait1.as_mut().poll(&mut Context::from_waker(&waker1)),
        Poll::Pending
    ));
    assert!(matches!(
        wait2.as_mut().poll(&mut Context::from_waker(&waker2)),
        Poll::Pending
    ));
    token.cancel();
    token.cancel();
    assert_eq!(first.0.load(Ordering::SeqCst), 1);
    assert_eq!(second.0.load(Ordering::SeqCst), 1);
    assert!(token.is_cancelled());
    assert!(matches!(
        wait1.as_mut().poll(&mut Context::from_waker(&waker1)),
        Poll::Ready(())
    ));
    assert!(matches!(
        wait2.as_mut().poll(&mut Context::from_waker(&waker2)),
        Poll::Ready(())
    ));
    assert!(matches!(
        std::pin::pin!(token.cancelled())
            .as_mut()
            .poll(&mut Context::from_waker(&waker1)),
        Poll::Ready(())
    ));
}

fn dropping_waiter_unregisters_its_waker<T: ShutdownToken>(token: T) {
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut wait = Box::pin(token.cancelled());
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(wait);
    token.cancel();
    assert_eq!(counter.0.load(Ordering::SeqCst), 0);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_cancellation_contract() {
    cancellation_wakes_all_registered_waiters(crate::async_driver::TokioShutdownToken::new());
    dropping_waiter_unregisters_its_waker(crate::async_driver::TokioShutdownToken::new());
}

#[cfg(feature = "smol")]
#[test]
fn smol_cancellation_contract() {
    cancellation_wakes_all_registered_waiters(crate::async_driver::SmolShutdownToken::new());
    dropping_waiter_unregisters_its_waker(crate::async_driver::SmolShutdownToken::new());
}
