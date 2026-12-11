use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::error::Result;
use crate::future::sync_future::{BorrowedFluxFuture, OwnedFluxFuture};

/// A struct providing the shared state between the Flux runtime and Rust async runtime
struct SharedState {
    /// The waker for the Rust async runtime
    waker: Option<Waker>,
    /// The completed Flux future, set the first time the continuation runs.
    result: Option<OwnedFluxFuture>,
    /// Whether the continuation has already delivered a result.
    ///
    /// Flux keeps the continuation registered across `reset`, so it can run again for a
    /// future that is fulfilled repeatedly (e.g., a streaming RPC). A `Future` only
    /// completes once, so every run after the first is ignored.
    completed: bool,
}

/// A Rust Future wrapper around `flux_future_t`.
///
/// This struct is always constructed with a `FluxFuture<'static>`, meaning the
/// Rust object must have ownership over the underlying `flux_future_t`. If you have a more
/// generic `FluxFuture<'a>`, you should first call `FluxFuture::to_owned` to get a `FluxFuture<'static>`.
///
/// # Reactor requirement
///
/// The wrapped future must be associated with a reactor (see `FluxFuture::set_reactor`),
/// or `AsyncFluxFuture::new` fails with `EINVAL`. Futures returned by handle-backed calls
/// (e.g., RPCs) already have the handle's reactor. The reactor must also be *driven* for the
/// future to complete: use one of the drivers in `crate::async_driver`, or the awaited
/// future stays pending forever.
///
/// # Ownership
///
/// The continuation registered with Flux is owned by the C future itself, so it is freed
/// with the future whether or not it ever runs, and it can safely run more than once.
/// This future is thread-local and must be driven on the same thread as its reactor.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<flux_core::future::AsyncFluxFuture>();
/// ```
pub struct AsyncFluxFuture {
    _inner: OwnedFluxFuture,
    bridge_id: u64,
    state: Rc<RefCell<SharedState>>,
}

impl AsyncFluxFuture {
    /// Creates a new AsyncFluxFuture from a Flux future.
    ///
    /// Flux has one continuation slot per future. This returns an error if a
    /// conflicting async bridge, synchronous continuation, or composite
    /// operation has already claimed that slot. After this bridge completes or
    /// is dropped, another bridge can be registered, including after `reset`.
    pub fn new(mut future: OwnedFluxFuture) -> Result<Self> {
        // Flux futures have one `then` continuation slot. Claim it before registration, so
        // multiple wrappers cannot silently replace one another's callback.
        let bridge_id = future.begin_async_bridge()?;

        // Create the shared state between Flux runtime and Rust async runtime
        let state = Rc::new(RefCell::new(SharedState {
            waker: None,
            result: None,
            completed: false,
        }));

        // The closure is stored in (and freed with) the C future, so it may be invoked any
        // number of times and is never leaked if it is not invoked at all.
        let state_for_callback = Rc::clone(&state);
        let registration = future.then_for_async_bridge(
            -1.0,
            move |completed_future: &mut BorrowedFluxFuture<'_>| {
                // Release the borrow before waking: a waker may synchronously poll.
                let waker = {
                    let mut state = state_for_callback.borrow_mut();
                    if state.completed {
                        return;
                    }
                    match completed_future.to_owned() {
                        Ok(owned) => state.result = Some(owned),
                        // Without a result there is nothing to deliver; try again on a later run
                        Err(_) => return,
                    }
                    state.completed = true;
                    state.waker.take()
                };
                // Completion makes the slot available for a later wrapper, even while this
                // completed Rust Future object is still alive. Release it before waking, since
                // a waker may synchronously construct another wrapper.
                completed_future.end_async_bridge(bridge_id);
                if let Some(waker) = waker {
                    waker.wake();
                }
            },
        );
        if let Err(error) = registration {
            future.end_async_bridge(bridge_id);
            return Err(error);
        }

        Ok(Self {
            _inner: future,
            bridge_id,
            state,
        })
    }
}

impl Future for AsyncFluxFuture {
    type Output = OwnedFluxFuture;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Waker clone and drop may run arbitrary user code. Neither may run with the state
        // borrowed, since that code may synchronously poll or drive the reactor.
        let new_waker = cx.waker().clone();
        let (poll, old_waker) = {
            let mut state = self.state.borrow_mut();
            if let Some(result) = state.result.take() {
                (Poll::Ready(result), Some(new_waker))
            } else if state
                .waker
                .as_ref()
                .is_some_and(|w| w.will_wake(&new_waker))
            {
                (Poll::Pending, Some(new_waker))
            } else {
                (Poll::Pending, state.waker.replace(new_waker))
            }
        };
        drop(old_waker);
        poll
    }
}

impl Drop for AsyncFluxFuture {
    fn drop(&mut self) {
        // Drop the waker and any undelivered result outside of the borrow.
        //
        // The undelivered result is a reference to the same C future that owns the
        // continuation (which owns this state). If it were left in place, the C future could
        // never be destroyed and everything would leak.
        let (waker, result) = {
            let mut state = self.state.borrow_mut();
            state.completed = true;
            (state.waker.take(), state.result.take())
        };
        self._inner.end_async_bridge(self.bridge_id);
        drop(waker);
        drop(result);
    }
}
