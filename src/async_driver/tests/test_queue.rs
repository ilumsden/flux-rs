use super::super::handler::{DRAIN_BATCH_SIZE, Item, channel};
use crate::error::FluxError;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::task::{Context, Wake, Waker};

struct Counter(AtomicUsize);

impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn bounded_queue_wakes_sender_and_closes() {
    let (mut sender, mut receiver, _completion) = channel(1);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut first = Box::pin(sender.send(Some(vec![1])));
    assert_eq!(first.as_mut().poll(&mut cx), Poll::Ready(true));
    drop(first);
    let mut second = Box::pin(sender.send(Some(vec![2])));
    assert!(second.as_mut().poll(&mut cx).is_pending());
    let mut read = Box::pin(receiver.recv());
    assert!(
        matches!(read.as_mut().poll(&mut cx), Poll::Ready(Some(Item::Response(Some(bytes)))) if bytes == [1])
    );
    drop(read);
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert_eq!(second.as_mut().poll(&mut cx), Poll::Ready(true));
    drop(second);
    let mut third = std::pin::pin!(sender.send(None));
    assert!(third.as_mut().poll(&mut cx).is_pending());
    drop(receiver);
    assert_eq!(third.as_mut().poll(&mut cx), Poll::Ready(false));
}

#[test]
fn dropping_completion_wakes_receiver_even_if_sender_escaped() {
    let (mut sender, mut receiver, completion) = channel(1);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut read = std::pin::pin!(receiver.recv());
    assert!(read.as_mut().poll(&mut cx).is_pending());
    drop(completion);
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert!(matches!(read.as_mut().poll(&mut cx), Poll::Ready(None)));
    assert!(sender.is_closed());
    assert!(!sender.blocking_send(None));
}

#[test]
fn completion_drains_responses_before_result_and_closes_escaped_sender() {
    let (mut sender, mut receiver, completion) = channel(2);
    assert!(sender.blocking_send(Some(vec![1])));
    assert!(sender.blocking_send(Some(vec![2])));
    completion.finish(Ok(()));
    drop(completion);
    assert!(sender.is_closed());
    assert!(!sender.blocking_send(None));
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(counter);
    let mut cx = Context::from_waker(&waker);
    let mut read = Box::pin(receiver.recv());
    assert!(
        matches!(read.as_mut().poll(&mut cx), Poll::Ready(Some(Item::Response(Some(bytes)))) if bytes == [1])
    );
    drop(read);
    let mut read = Box::pin(receiver.recv());
    assert!(
        matches!(read.as_mut().poll(&mut cx), Poll::Ready(Some(Item::Response(Some(bytes)))) if bytes == [2])
    );
    drop(read);
    let mut read = std::pin::pin!(receiver.recv());
    assert!(matches!(
        read.as_mut().poll(&mut cx),
        Poll::Ready(Some(Item::Finished(Ok(()))))
    ));
}

#[test]
fn public_sender_drop_does_not_preempt_completion() {
    let (sender, mut receiver, completion) = channel(1);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut read = std::pin::pin!(receiver.recv());
    assert!(read.as_mut().poll(&mut cx).is_pending());
    drop(sender);
    assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    completion.finish(Ok(()));
    drop(completion);
    assert!(matches!(
        read.as_mut().poll(&mut cx),
        Poll::Ready(Some(Item::Finished(Ok(()))))
    ));
}

#[test]
fn completion_closes_pending_send_and_keeps_buffered_response() {
    let (mut sender, mut receiver, completion) = channel(1);
    assert!(sender.blocking_send(Some(vec![1])));
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut pending = Box::pin(sender.send(Some(vec![2])));
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    completion.finish(Err(FluxError::Io(std::io::Error::from_raw_os_error(
        libc::EINVAL,
    ))));
    drop(completion);
    assert!(counter.0.load(Ordering::SeqCst) > 0);
    assert_eq!(pending.as_mut().poll(&mut cx), Poll::Ready(false));
    drop(pending);
    let mut read = Box::pin(receiver.recv());
    assert!(
        matches!(read.as_mut().poll(&mut cx), Poll::Ready(Some(Item::Response(Some(bytes)))) if bytes == [1])
    );
    drop(read);
    let mut read = std::pin::pin!(receiver.recv());
    assert!(
        matches!(read.as_mut().poll(&mut cx), Poll::Ready(Some(Item::Finished(Err(error)))) if error.to_errno() == libc::EINVAL)
    );
}

#[test]
fn continuously_ready_queue_yields_between_batches() {
    let (mut sender, mut receiver, completion) = channel(DRAIN_BATCH_SIZE + 1);
    for i in 0..=DRAIN_BATCH_SIZE {
        assert!(sender.blocking_send(Some(vec![i as u8])));
    }
    completion.finish(Ok(()));
    drop(completion);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    for i in 0..DRAIN_BATCH_SIZE {
        let mut read = std::pin::pin!(receiver.recv());
        assert!(
            matches!(read.as_mut().poll(&mut cx), Poll::Ready(Some(Item::Response(Some(bytes)))) if bytes == [i as u8])
        );
    }
    let mut read = Box::pin(receiver.recv());
    assert!(read.as_mut().poll(&mut cx).is_pending());
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert!(
        matches!(read.as_mut().poll(&mut cx), Poll::Ready(Some(Item::Response(Some(bytes)))) if bytes == [DRAIN_BATCH_SIZE as u8])
    );
    drop(read);
    let mut read = std::pin::pin!(receiver.recv());
    assert!(matches!(
        read.as_mut().poll(&mut cx),
        Poll::Ready(Some(Item::Finished(Ok(()))))
    ));
}
