use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use flux_sys::core::{flux_future_destroy, flux_future_incref, flux_future_t};

use crate::error::FluxError;
use crate::flux_ptr_management::{
    BorrowFluxPtrNoArgs, Borrowed, FromFluxPtrNoArgs, IntoFluxPtr, Owned,
};
use crate::future::async_future::AsyncFluxFuture;
use crate::future::sync_future::BorrowedFluxFuture;
use crate::future::sync_future::{FluxFuture, create_wait_all_future, create_wait_any_future};
use crate::reactor::{Reactor, ReactorFlags};
use crate::tests::common::with_handle;

// =========================================================================
// Helpers
// =========================================================================

fn make_wait_all() -> FluxFuture {
    // SAFETY: this helper creates an empty collective, so it has no child callbacks to outlive it.
    unsafe { create_wait_all_future::<Owned<flux_future_t>>(HashMap::new()) }
        .expect("Failed to create empty wait_all future")
}

fn make_wait_any() -> FluxFuture {
    // SAFETY: this helper creates an empty collective, so it has no child callbacks to outlive it.
    unsafe { create_wait_any_future::<Owned<flux_future_t>>(HashMap::new()) }
        .expect("Failed to create empty wait_any future")
}

/// Build a wait_all future that has one unfulfilled child under the given name.
fn make_wait_all_with_child(name: &str) -> FluxFuture {
    let child = make_wait_all();
    let mut map = HashMap::new();
    map.insert(name.to_string(), child);
    // SAFETY: the returned parent owns the only child reference in this helper.
    unsafe { create_wait_all_future(map) }.expect("Failed to create wait_all future with child")
}

/// Increments a shared counter when dropped, to observe exactly when a Rust-side
/// callback closure is freed.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct PanicOnDrop(Arc<AtomicUsize>);

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
        std::panic::panic_any(PanickingPanicPayload);
    }
}

struct PanickingPanicPayload;

impl Drop for PanickingPanicPayload {
    fn drop(&mut self) {
        panic!("panic payload dropped");
    }
}

/// A future created with `FluxFuture::new` plus a standalone reactor attached, so that
/// `then` can be used and driven with `Reactor::run` without a broker connection.
fn make_future_with_reactor() -> (FluxFuture, Reactor) {
    let reactor = Reactor::new().expect("Failed to create reactor");
    let mut future = FluxFuture::new(|_| {}).expect("Failed to create future");
    future
        .set_reactor(&reactor)
        .expect("Failed to set reactor on future");
    (future, reactor)
}

#[derive(Debug, PartialEq)]
struct TestAux {
    value: u32,
    label: String,
}

// =========================================================================
// FluxFuture::new
// =========================================================================

#[test]
fn new_with_noop_callback_succeeds() {
    assert!(FluxFuture::new(|_| {}).is_ok());
}

#[test]
fn new_produces_non_null_future() {
    let future = FluxFuture::new(|_| {}).unwrap();
    assert!(!future.c_future.as_mut_ptr().is_null());
}

#[test]
fn new_future_is_owning() {
    let future = FluxFuture::new(|_| {}).unwrap();
    assert!(future.c_future.is_owned());
}

// =========================================================================
// Ownership of the initializer closure passed to FluxFuture::new
//
// The closure is handed to C as a raw pointer and may be invoked later (e.g., by
// `then` or `wait_for`), so it must live exactly as long as the C future, not as
// long as any particular Rust wrapper.
// =========================================================================

#[test]
fn init_closure_lives_until_last_c_reference_is_released() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let future = FluxFuture::new(move |_| {
        let _keep = &guard;
    })
    .unwrap();

    // Take a second reference through a wrapper that has no Rust-side state
    let ptr = future.c_future.as_mut_ptr();
    unsafe { flux_future_incref(ptr) };
    let other = unsafe { FluxFuture::from_ptr(ptr) }.unwrap();

    drop(future);
    assert_eq!(
        drops.load(Ordering::SeqCst),
        0,
        "initializer was freed while C still holds a reference to the future"
    );
    drop(other);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn init_closure_survives_clone_and_is_freed_once() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let future = FluxFuture::new(move |_| {
        let _keep = &guard;
    })
    .unwrap();
    let clone = future.clone();
    let owned = future.to_owned().unwrap();
    drop(future);
    drop(clone);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(owned);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn borrowed_and_from_ptr_wrappers_are_plain_wrappers() {
    let future = make_wait_all();
    let ptr = future.c_future.as_mut_ptr();
    let borrowed = unsafe { FluxFuture::borrow_ptr(ptr) }.unwrap();
    assert!(!borrowed.c_future.is_owned());
    unsafe { flux_future_incref(ptr) };
    let owned = unsafe { FluxFuture::from_ptr(ptr) }.unwrap();
    assert!(owned.c_future.is_owned());
}

// =========================================================================
// FluxFuture::then
// =========================================================================

#[test]
fn then_without_reactor_returns_error_and_frees_callback() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let mut future = FluxFuture::new(|_| {}).unwrap();
    let res = future.then(-1.0, move |_f: &mut BorrowedFluxFuture<'_>| {
        let _keep = &guard;
    });
    assert!(res.is_err(), "flux_future_then requires a reactor");
    drop(future);
    assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "callback must be freed exactly once when the future is destroyed"
    );
}

#[test]
fn then_callback_is_freed_when_future_is_dropped_without_firing() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let (mut future, _reactor) = make_future_with_reactor();
    future
        .then(-1.0, move |_f: &mut BorrowedFluxFuture<'_>| {
            let _keep = &guard;
        })
        .unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(future);
    assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "callback leaked because the future was dropped before it fired"
    );
}

#[test]
fn replacing_then_releases_previous_callback_and_last_reference_releases_slot() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut future, _reactor) = make_future_with_reactor();
    let alias = future.clone();

    for expected in 0..16 {
        let guard = DropCounter(drops.clone());
        future
            .then(-1.0, move |_| {
                let _keep = &guard;
            })
            .unwrap();
        assert_eq!(
            drops.load(Ordering::SeqCst),
            expected,
            "each replacement must release the previous callback immediately"
        );
    }
    drop(future);
    assert_eq!(drops.load(Ordering::SeqCst), 15);
    drop(alias);
    assert_eq!(drops.load(Ordering::SeqCst), 16);
}

#[test]
fn then_self_replacement_keeps_running_callback_alive_until_return() {
    let old_drops = Arc::new(AtomicUsize::new(0));
    let new_drops = Arc::new(AtomicUsize::new(0));
    let calls = Rc::new(Cell::new(0));
    let replacement_ok = Rc::new(Cell::new(false));
    let drops_during_callback = Rc::new(Cell::new(usize::MAX));
    let old_guard = DropCounter(old_drops.clone());
    let old_drops_in_cb = old_drops.clone();
    let new_drops_in_cb = new_drops.clone();
    let calls_in_cb = calls.clone();
    let replacement_ok_in_cb = replacement_ok.clone();
    let drops_in_cb = drops_during_callback.clone();
    let (mut future, mut reactor) = make_future_with_reactor();
    future
        .then(-1.0, move |f| {
            let _keep = &old_guard;
            // FnMut cannot move its captures out; move a fresh guard into the replacement.
            let replacement_guard = DropCounter(new_drops_in_cb.clone());
            let calls = calls_in_cb.clone();
            replacement_ok_in_cb.set(
                f.then(-1.0, move |_| {
                    let _keep = &replacement_guard;
                    calls.set(calls.get() + 1);
                })
                .is_ok(),
            );
            drops_in_cb.set(old_drops_in_cb.load(Ordering::SeqCst));
        })
        .unwrap();

    future.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert!(replacement_ok.get());
    assert_eq!(
        drops_during_callback.get(),
        0,
        "in-flight callback was freed"
    );
    assert_eq!(old_drops.load(Ordering::SeqCst), 1);
    assert_eq!(new_drops.load(Ordering::SeqCst), 0);
    future.reset().unwrap();
    future.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(calls.get(), 1);
    drop(future);
    assert_eq!(new_drops.load(Ordering::SeqCst), 1);
}

#[test]
fn rejected_then_keeps_async_callback_live_and_drops_rejected_capture() {
    use std::task::Wake;

    struct Counter(AtomicUsize);
    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let (future, mut reactor) = make_future_with_reactor();
    let mut producer = future.clone();
    let mut async_future = AsyncFluxFuture::new(future).unwrap();
    let wake_count = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(wake_count.clone());
    assert!(
        Pin::new(&mut async_future)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let guard = DropCounter(drops.clone());
    assert!(
        producer
            .then(-1.0, move |_| {
                let _keep = &guard;
            })
            .is_err()
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    producer.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(wake_count.0.load(Ordering::SeqCst), 1);
    assert!(
        Pin::new(&mut async_future)
            .poll(&mut Context::from_waker(&waker))
            .is_ready()
    );
}

#[test]
fn failed_native_then_registration_keeps_previous_callback() {
    use flux_sys::core::flux_future_set_reactor;

    let old_drops = Arc::new(AtomicUsize::new(0));
    let rejected_drops = Arc::new(AtomicUsize::new(0));
    let old_guard = DropCounter(old_drops.clone());
    let calls = Rc::new(Cell::new(0));
    let calls_in_cb = calls.clone();
    let (mut future, mut reactor) = make_future_with_reactor();
    future
        .then(-1.0, move |_| {
            let _keep = &old_guard;
            calls_in_cb.set(calls_in_cb.get() + 1);
        })
        .unwrap();

    // A missing reactor makes Flux reject the replacement before changing its callback slot.
    // Restore the same reactor immediately; the wrapper's owned reactor reference remains alive.
    let raw = future.c_future.as_mut_ptr();
    unsafe { flux_future_set_reactor(raw, std::ptr::null_mut()) };
    let rejected_guard = DropCounter(rejected_drops.clone());
    let result = future.then(-1.0, move |_| {
        let _keep = &rejected_guard;
    });
    unsafe { flux_future_set_reactor(raw, reactor.c_reactor.as_mut_ptr()) };
    assert!(result.is_err());
    assert_eq!(old_drops.load(Ordering::SeqCst), 0);
    assert_eq!(rejected_drops.load(Ordering::SeqCst), 1);
    future.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(calls.get(), 1);
    drop(future);
    assert_eq!(old_drops.load(Ordering::SeqCst), 1);
}

#[test]
fn then_callback_runs_when_future_is_fulfilled() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_in_cb = calls.clone();
    let (mut future, mut reactor) = make_future_with_reactor();
    future
        .then(-1.0, move |_f: &mut BorrowedFluxFuture<'_>| {
            calls_in_cb.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    future.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn then_callback_can_fire_repeatedly_after_reset() {
    // Flux keeps the continuation (and its argument) registered across `reset`, so a
    // streaming future invokes it once per fulfillment. Each invocation must borrow the
    // callback state rather than consuming it.
    let calls = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let calls_in_cb = calls.clone();
    let guard = DropCounter(drops.clone());
    let (mut future, mut reactor) = make_future_with_reactor();
    future
        .then(-1.0, move |f: &mut BorrowedFluxFuture<'_>| {
            let _keep = &guard;
            calls_in_cb.fetch_add(1, Ordering::SeqCst);
            f.reset().unwrap();
        })
        .unwrap();

    for expected in 1..=3 {
        future.fulfill(None::<Box<()>>).unwrap();
        reactor.run(ReactorFlags::NOWAIT).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), expected);
        assert_eq!(
            drops.load(Ordering::SeqCst),
            0,
            "callback state was freed by an invocation"
        );
    }
    drop(future);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn callbacks_can_capture_thread_local_state() {
    let initialized = Rc::new(Cell::new(0));
    let init_capture = Rc::clone(&initialized);
    let mut future = FluxFuture::new(move |_| init_capture.set(init_capture.get() + 1)).unwrap();
    let mut reactor = Reactor::new().unwrap();
    future.set_reactor(&reactor).unwrap();
    let calls = Rc::new(Cell::new(0));
    let callback_capture = Rc::clone(&calls);
    future
        .then(-1.0, move |_| {
            callback_capture.set(callback_capture.get() + 1)
        })
        .unwrap();
    assert_eq!(initialized.get(), 1);
    future.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(calls.get(), 1);
}

#[test]
fn initializer_cannot_recursively_register_then() {
    let nested_rejected = Rc::new(Cell::new(false));
    let nested_result = nested_rejected.clone();
    let mut future = FluxFuture::new(move |future| {
        nested_result.set(future.then(-1.0, |_| {}).is_err());
    })
    .unwrap();
    let reactor = Reactor::new().unwrap();
    future.set_reactor(&reactor).unwrap();
    future.then(-1.0, |_| {}).unwrap();
    assert!(nested_rejected.get());
}

#[test]
fn initializer_cannot_rearm_async_bridge_during_native_registration() {
    let nested_rejected = Rc::new(Cell::new(false));
    let observed = nested_rejected.clone();
    let mut future = FluxFuture::new(move |future| {
        observed.set(AsyncFluxFuture::new(future.to_owned().unwrap()).is_err());
    })
    .unwrap();
    let reactor = Reactor::new().unwrap();
    future.set_reactor(&reactor).unwrap();
    let bridge = AsyncFluxFuture::new(future).unwrap();
    assert!(nested_rejected.get());
    drop(bridge);
}

#[test]
fn panicking_replaced_callback_is_contained_and_registration_remains_usable() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = PanicOnDrop(drops.clone());
    let (mut future, _reactor) = make_future_with_reactor();
    future
        .then(-1.0, move |_| {
            let _keep = &guard;
        })
        .unwrap();
    future.then(-1.0, |_| {}).unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    future.then(-1.0, |_| {}).unwrap();
}

#[test]
fn panicking_rejected_callback_does_not_mask_native_error() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = PanicOnDrop(drops.clone());
    let mut future = FluxFuture::new(|_| {}).unwrap();
    let error = future
        .then(-1.0, move |_| {
            let _keep = &guard;
        })
        .unwrap_err();
    assert_eq!(error.to_errno(), libc::EINVAL);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn async_future_can_be_rewrapped_after_reset() {
    let (future, mut reactor) = make_future_with_reactor();
    let mut producer = future.clone();
    let mut context = Context::from_waker(Waker::noop());
    let mut future = AsyncFluxFuture::new(future).unwrap();

    for value in 0..3u32 {
        assert!(matches!(
            Pin::new(&mut future).poll(&mut context),
            Poll::Pending
        ));
        producer.fulfill(Some(Box::new(value))).unwrap();
        reactor.run(ReactorFlags::NOWAIT).unwrap();
        let Poll::Ready(mut completed) = Pin::new(&mut future).poll(&mut context) else {
            panic!("future did not complete for value {value}");
        };
        let result = completed.get().unwrap() as *const u32;
        assert_eq!(unsafe { *result }, value);
        completed.reset().unwrap();
        drop(future);
        future = AsyncFluxFuture::new(completed).unwrap();
    }
}

#[test]
fn async_future_rejects_second_active_wrapper_and_releases_claim_on_drop() {
    let (future, _reactor) = make_future_with_reactor();
    let clone = future.clone();
    let async_future = AsyncFluxFuture::new(future).unwrap();

    assert!(matches!(
        AsyncFluxFuture::new(clone.clone()),
        Err(FluxError::Logic(_))
    ));
    drop(async_future);

    // Dropping the first wrapper relinquishes the single Flux `then` slot.
    let async_future = AsyncFluxFuture::new(clone).unwrap();
    drop(async_future);
}

#[test]
fn completed_bridge_can_be_rewrapped_before_old_wrapper_is_dropped() {
    let (future, mut reactor) = make_future_with_reactor();
    let mut producer = future.clone();
    let mut old = AsyncFluxFuture::new(future).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(
        Pin::new(&mut old).poll(&mut context),
        Poll::Pending
    ));

    producer.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    let Poll::Ready(mut completed) = Pin::new(&mut old).poll(&mut context) else {
        panic!("first async bridge did not complete");
    };
    completed.reset().unwrap();
    let next = AsyncFluxFuture::new(completed).unwrap();

    // Dropping the stale completed wrapper must not release the newer wrapper's claim.
    drop(old);
    assert!(matches!(
        AsyncFluxFuture::new(producer.clone()),
        Err(FluxError::Logic(_))
    ));
    drop(next);
    assert!(AsyncFluxFuture::new(producer).is_ok());
}

#[test]
fn async_future_rejects_existing_synchronous_then_callback() {
    let (mut future, _reactor) = make_future_with_reactor();
    future.then(-1.0, |_| {}).unwrap();
    assert!(matches!(
        AsyncFluxFuture::new(future),
        Err(FluxError::Logic(_))
    ));
}

#[test]
fn public_then_cannot_replace_active_async_bridge() {
    let (future, mut reactor) = make_future_with_reactor();
    let mut producer = future.clone();
    let mut async_future = AsyncFluxFuture::new(future).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(
        Pin::new(&mut async_future).poll(&mut context),
        Poll::Pending
    ));

    assert!(matches!(
        producer.then(-1.0, |_| {}),
        Err(FluxError::Logic(_))
    ));
    producer.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert!(matches!(
        Pin::new(&mut async_future).poll(&mut context),
        Poll::Ready(_)
    ));

    // Completion relinquishes the bridge slot, so normal `then` registration can proceed.
    producer.reset().unwrap();
    let calls = Rc::new(Cell::new(0));
    let calls_in_cb = Rc::clone(&calls);
    producer
        .then(-1.0, move |_| calls_in_cb.set(calls_in_cb.get() + 1))
        .unwrap();
    producer.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(calls.get(), 1);
}

#[test]
fn then_callback_panic_is_contained() {
    let (mut future, mut reactor) = make_future_with_reactor();
    future
        .then(-1.0, |_f: &mut BorrowedFluxFuture<'_>| {
            panic!("intentional panic in then callback");
        })
        .unwrap();
    future.fulfill(None::<Box<()>>).unwrap();
    // A panic must not unwind across the C frames of the reactor
    assert!(reactor.run(ReactorFlags::NOWAIT).is_ok());
}

// =========================================================================
// set_aux / get_aux / get_aux_raw
// =========================================================================

#[test]
fn set_aux_and_get_aux_round_trips_struct() {
    let mut future = make_wait_all();
    let data = TestAux {
        value: 42,
        label: "hello".to_string(),
    };
    future.set_aux("test.aux.struct", data).unwrap();
    let retrieved = future.get_aux::<TestAux>("test.aux.struct").unwrap();
    assert_eq!(retrieved.value, 42);
    assert_eq!(retrieved.label, "hello");
}

#[test]
fn set_aux_and_get_aux_round_trips_primitive() {
    let mut future = make_wait_all();
    future.set_aux("test.aux.u32", 99u32).unwrap();
    let retrieved = future.get_aux::<u32>("test.aux.u32").unwrap();
    assert_eq!(*retrieved, 99u32);
}

#[test]
fn set_aux_nul_byte_key_returns_error() {
    let mut future = make_wait_all();
    assert!(future.set_aux("bad\0key", 42u32).is_err());
}

#[test]
fn get_aux_missing_key_returns_error() {
    let future = make_wait_all();
    assert!(future.get_aux::<u32>("nonexistent.key").is_err());
}

#[test]
fn get_aux_type_mismatch_returns_logic_error() {
    let mut future = make_wait_all();
    future.set_aux("test.typed", 42u32).unwrap();
    assert!(matches!(
        future.get_aux::<String>("test.typed"),
        Err(FluxError::Logic(_))
    ));
}

#[test]
fn get_aux_raw_returns_non_null_after_set() {
    let mut future = make_wait_all();
    future.set_aux("test.raw", 42u32).unwrap();
    let ptr = future.get_aux_raw("test.raw").unwrap();
    assert!(!ptr.is_null());
}

#[test]
fn get_aux_raw_nul_byte_key_returns_error() {
    let future = make_wait_all();
    assert!(future.get_aux_raw("bad\0key").is_err());
}

#[test]
fn future_internal_aux_namespace_is_reserved_for_all_public_accessors() {
    let (mut future, mut reactor) = make_future_with_reactor();
    let calls = Rc::new(Cell::new(0));
    let captured = Rc::clone(&calls);
    future
        .then(-1.0, move |_| captured.set(captured.get() + 1))
        .unwrap();

    for key in [
        "flux.rust.future_init_callback",
        "flux.rust.future_continuations",
        "flux.rust.future_reactor",
        "flux.rust.future_other_internal_key",
        "flux::chained",
        "flux::composite",
        "flux::parent",
    ] {
        assert!(matches!(
            future.set_aux(key, 42u32),
            Err(FluxError::Logic(_))
        ));
        assert!(matches!(
            future.get_aux::<u32>(key),
            Err(FluxError::Logic(_))
        ));
        assert!(matches!(future.get_aux_raw(key), Err(FluxError::Logic(_))));
    }
    future.set_aux("flux.rustish.user", 42u32).unwrap();
    assert_eq!(*future.get_aux::<u32>("flux.rustish.user").unwrap(), 42);
    future.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(calls.get(), 1);
}

#[test]
fn aux_destructor_panic_is_contained_on_replacement_and_destruction() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut future = make_wait_all();
    future
        .set_aux("user.panic", PanicOnDrop(drops.clone()))
        .unwrap();
    future
        .set_aux("user.panic", PanicOnDrop(drops.clone()))
        .unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    drop(future);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
}

// =========================================================================
// set_reactor / get_reactor
// =========================================================================

#[test]
fn set_reactor_and_get_reactor_succeeds() {
    let mut future = make_wait_all();
    let reactor = Reactor::new().unwrap();
    future.set_reactor(&reactor).unwrap();
    assert!(unsafe { future.get_reactor().is_ok() });
}

#[test]
fn get_reactor_after_set_produces_non_owning_reactor() {
    let mut future = make_wait_all();
    let reactor = Reactor::new().unwrap();
    future.set_reactor(&reactor).unwrap();
    let borrowed = unsafe { future.get_reactor().unwrap() };
    assert!(!borrowed.c_reactor.is_owned());
}

#[test]
fn get_reactor_after_set_is_usable() {
    let mut future = make_wait_all();
    let reactor = Reactor::new().unwrap();
    future.set_reactor(&reactor).unwrap();
    let borrowed = unsafe { future.get_reactor().unwrap() };
    assert!(borrowed.now().is_ok());
}

// =========================================================================
// set_flux / get_flux
// =========================================================================

#[test]
fn set_flux_and_get_flux_succeeds() {
    with_handle(|h| {
        let mut future = make_wait_all();
        future.set_flux(h);
        assert!(unsafe { future.get_flux().is_ok() });
    });
}

#[test]
fn get_flux_after_set_produces_non_owning_handle() {
    with_handle(|h| {
        let mut future = make_wait_all();
        future.set_flux(h);
        let borrowed = unsafe { future.get_flux().unwrap() };
        assert!(!borrowed.h.is_owned());
    });
}

#[test]
fn get_flux_after_set_is_usable() {
    with_handle(|h| {
        let mut future = make_wait_all();
        future.set_flux(h);
        let borrowed = unsafe { future.get_flux().unwrap() };
        assert!(borrowed.get_rank().is_ok());
    });
}

// =========================================================================
// create_wait_all_future
// =========================================================================

#[test]
fn create_wait_all_empty_map_succeeds() {
    // SAFETY: empty collectives have no child callback targets.
    assert!(unsafe { create_wait_all_future::<Owned<flux_future_t>>(HashMap::new()) }.is_ok());
    assert!(
        unsafe { create_wait_all_future::<Borrowed<'_, flux_future_t>>(HashMap::new()) }.is_ok()
    );
}

#[test]
fn create_wait_all_with_one_child_succeeds() {
    let child = make_wait_all();
    let mut map = HashMap::new();
    map.insert("child".to_string(), child);
    assert!(unsafe { create_wait_all_future(map) }.is_ok());
}

#[test]
fn create_wait_all_with_multiple_children_succeeds() {
    let mut map = HashMap::new();
    map.insert("a".to_string(), make_wait_all());
    map.insert("b".to_string(), make_wait_all());
    map.insert("c".to_string(), make_wait_all());
    assert!(unsafe { create_wait_all_future(map) }.is_ok());
}

#[test]
fn create_wait_all_nul_byte_child_name_returns_error() {
    let mut map = HashMap::new();
    map.insert("bad\0name".to_string(), make_wait_all());
    assert!(unsafe { create_wait_all_future(map) }.is_err());
}

// =========================================================================
// create_wait_any_future
// =========================================================================

#[test]
fn create_wait_any_empty_map_succeeds() {
    // SAFETY: empty collectives have no child callback targets.
    assert!(unsafe { create_wait_any_future::<Owned<flux_future_t>>(HashMap::new()) }.is_ok());
    assert!(
        unsafe { create_wait_any_future::<Borrowed<'_, flux_future_t>>(HashMap::new()) }.is_ok()
    );
}

#[test]
fn create_wait_any_with_one_child_succeeds() {
    let child = make_wait_any();
    let mut map = HashMap::new();
    map.insert("child".to_string(), child);
    assert!(unsafe { create_wait_any_future(map) }.is_ok());
}

#[test]
fn create_wait_any_nul_byte_child_name_returns_error() {
    let mut map = HashMap::new();
    map.insert("bad\0name".to_string(), make_wait_any());
    assert!(unsafe { create_wait_any_future(map) }.is_err());
}

// =========================================================================
// Clone
// =========================================================================

#[test]
fn clone_produces_non_null_future() {
    let future = make_wait_all();
    let clone = future.clone();
    assert!(!clone.c_future.as_mut_ptr().is_null());
}

#[test]
fn clone_and_original_have_same_pointer() {
    // incref-based clone shares the same underlying flux_future_t.
    let future = make_wait_all();
    let clone = future.clone();
    assert_eq!(future.c_future.as_mut_ptr(), clone.c_future.as_mut_ptr());
}

#[test]
fn clone_remains_valid_after_original_dropped() {
    let clone = {
        let future = make_wait_all();
        future.clone()
    }; // original dropped here; clone holds a ref
    assert!(!clone.c_future.as_mut_ptr().is_null());
}

// =========================================================================
// to_owned
// =========================================================================

#[test]
fn to_owned_succeeds() {
    let future = make_wait_all();
    assert!(future.to_owned().is_ok());
}

#[test]
fn to_owned_produces_non_null_future() {
    let future = make_wait_all();
    let owned = future.to_owned().unwrap();
    assert!(!owned.c_future.as_mut_ptr().is_null());
}

#[test]
fn to_owned_shares_pointer_with_source() {
    // to_owned uses incref; the pointer should be identical.
    let future = make_wait_all();
    let owned = future.to_owned().unwrap();
    assert_eq!(future.c_future.as_mut_ptr(), owned.c_future.as_mut_ptr());
}

#[test]
fn to_owned_remains_valid_after_source_dropped() {
    let owned: FluxFuture = {
        let future = make_wait_all();
        future.to_owned().unwrap()
    };
    assert!(!owned.c_future.as_mut_ptr().is_null());
}

// =========================================================================
// first_child / next_child
// =========================================================================

#[test]
fn first_child_on_empty_collective_returns_none() {
    let future = make_wait_all();
    assert!(future.first_child().unwrap().is_none());
}

#[test]
fn first_child_on_populated_collective_returns_some() {
    let future = make_wait_all_with_child("alpha");
    assert!(future.first_child().unwrap().is_some());
}

#[test]
fn first_child_name_matches_inserted_name() {
    let future = make_wait_all_with_child("myname");
    assert_eq!(future.first_child().unwrap().as_deref(), Some("myname"));
}

#[test]
fn next_child_on_empty_collective_returns_none() {
    let future = make_wait_all();
    future.first_child().unwrap(); // initialise the cursor
    assert!(future.next_child().unwrap().is_none());
}

#[test]
fn next_child_after_single_child_returns_none() {
    // first_child returns the only entry; next_child should exhaust the cursor.
    let future = make_wait_all_with_child("only");
    future.first_child().unwrap();
    assert!(future.next_child().unwrap().is_none());
}

#[test]
fn next_child_iterates_all_children() {
    let mut map = HashMap::new();
    map.insert("x".to_string(), make_wait_all());
    map.insert("y".to_string(), make_wait_all());
    // SAFETY: the children remain owned by the collective for its complete lifetime.
    let future = unsafe { create_wait_all_future(map).unwrap() };

    let first = future.first_child().unwrap();
    assert!(first.is_some());
    let second = future.next_child().unwrap();
    assert!(second.is_some());
    let third = future.next_child().unwrap();
    assert!(third.is_none());
}

// =========================================================================
// get_child
// =========================================================================

#[test]
fn get_child_nonexistent_returns_none() {
    let future = make_wait_all_with_child("real");
    assert!(future.get_child("nonexistent").unwrap().is_none());
}

#[test]
fn get_child_existing_returns_some() {
    let future = make_wait_all_with_child("present");
    assert!(future.get_child("present").unwrap().is_some());
}

#[test]
fn get_child_nul_byte_name_returns_error() {
    let future = make_wait_all_with_child("good");
    assert!(future.get_child("bad\0name").is_err());
}

#[test]
fn get_child_pointer_is_borrowed_not_owned() {
    // get_child uses BorrowFluxPtr; the returned future should be non-owning
    // so that the parent's destructor remains responsible for the child.
    let future = make_wait_all_with_child("child");
    let child = future.get_child("child").unwrap().unwrap();
    assert!(!child.c_future.is_owned());
}

// =========================================================================
// BorrowFluxPtr / FromFluxPtr
// =========================================================================

#[test]
fn borrow_ptr_produces_non_owning_future() {
    let future = make_wait_all();
    let ptr = future.c_future.as_mut_ptr();
    let borrowed = unsafe { FluxFuture::borrow_ptr(ptr) }.unwrap();
    assert!(!borrowed.c_future.is_owned());
}

#[test]
fn borrow_ptr_null_returns_error() {
    let result = unsafe { FluxFuture::borrow_ptr(std::ptr::null_mut()) };
    assert!(result.is_err());
}

#[test]
fn from_ptr_produces_owning_future() {
    let future = make_wait_all();
    let ptr = future.c_future.as_mut_ptr();
    // incref so both future and owned drop cleanly
    unsafe { flux_future_incref(ptr) };
    let owned = unsafe { FluxFuture::from_ptr(ptr) }.unwrap();
    assert!(owned.c_future.is_owned());
}

#[test]
fn from_ptr_null_returns_error() {
    let result = unsafe { FluxFuture::from_ptr(std::ptr::null_mut()) };
    assert!(result.is_err());
}

#[test]
fn borrowed_future_first_child_is_usable() {
    let future = make_wait_all_with_child("test");
    let ptr = future.c_future.as_mut_ptr();
    let borrowed = unsafe { FluxFuture::borrow_ptr(ptr) }.unwrap();
    assert!(borrowed.first_child().unwrap().is_some());
}

// =========================================================================
// AsFluxPtr / IntoFluxPtr
// =========================================================================

#[test]
fn as_mut_ptr_returns_non_null() {
    let future = make_wait_all();
    assert!(!future.c_future.as_mut_ptr().is_null());
}

#[test]
fn as_mut_ptr_and_into_raw_return_same_pointer() {
    let future = make_wait_all();
    let ptr = future.c_future.as_mut_ptr();
    let raw = future.into_raw();
    assert_eq!(ptr, raw);
    unsafe { flux_future_destroy(raw) };
}

#[test]
fn into_raw_returns_non_null_and_suppresses_destructor() {
    let future = make_wait_all();
    let ptr = future.into_raw();
    assert!(!ptr.is_null());
    unsafe { flux_future_destroy(ptr) };
}

// =========================================================================
// check_error
// =========================================================================

#[test]
fn check_error_on_fresh_future_returns_ok() {
    let future = make_wait_all();
    assert!(future.check_error().is_ok());
}

// =========================================================================
// reset
// =========================================================================

#[test]
fn reset_on_fresh_future_succeeds() {
    let mut future = make_wait_all();
    assert!(future.reset().is_ok());
}

#[test]
fn reset_on_fulfilled_future_succeeds() {
    let mut future = make_wait_all();
    future.fulfill(Some(Box::new(42u32))).unwrap();
    assert!(future.reset().is_ok());
}

// =========================================================================
// fulfill / get
// =========================================================================

#[test]
fn fulfill_then_get_returns_stored_pointer() {
    let mut future = make_wait_all();
    future.fulfill(Some(Box::new(42u32))).unwrap();
    let result = future.get().unwrap();
    assert!(!result.is_null());
}

#[test]
fn fulfill_with_data_then_get_returns_nonnull() {
    let mut future = make_wait_all();
    future.fulfill(Some(Box::new(99u64))).unwrap();
    assert!(!future.get().unwrap().is_null());
}

#[test]
fn fulfilled_data_lives_until_last_future_reference_is_dropped() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut future = FluxFuture::new(|_| {}).unwrap();
    future
        .fulfill(Some(Box::new(DropCounter(drops.clone()))))
        .unwrap();
    let clone = future.clone();
    drop(future);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(clone);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn fulfilled_data_destructor_panic_is_contained() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut future = FluxFuture::new(|_| {}).unwrap();
    future
        .fulfill(Some(Box::new(PanicOnDrop(drops.clone()))))
        .unwrap();
    drop(future);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn reset_drops_current_result_and_retains_queued_result() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut future = FluxFuture::new(|_| {}).unwrap();
    future
        .fulfill(Some(Box::new(DropCounter(drops.clone()))))
        .unwrap();
    future
        .fulfill(Some(Box::new(DropCounter(drops.clone()))))
        .unwrap();
    future.reset().unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    drop(future);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
}

// =========================================================================
// fulfill_error / check_error
// =========================================================================

#[test]
fn fulfill_error_with_errstr_then_check_error_returns_err() {
    let mut future = make_wait_all();
    future
        .fulfill_error(libc::ENOENT, Some("not found"))
        .unwrap();
    assert!(future.check_error().is_err());
}

#[test]
fn fulfill_error_without_errstr_then_check_error_returns_logic_error() {
    // No error string → flux_future_error_string returns NULL → Logic error
    let mut future = make_wait_all();
    future.fulfill_error(libc::ENOENT, None).unwrap();
    assert!(matches!(future.check_error(), Err(FluxError::Logic(_))));
}

#[test]
fn fulfill_error_message_is_preserved_in_check_error() {
    let mut future = make_wait_all();
    future
        .fulfill_error(libc::ENOENT, Some("custom message"))
        .unwrap();
    match future.check_error() {
        Err(FluxError::Logic(msg)) => {
            assert!(msg.contains("custom message"), "Expected message in: {msg}")
        }
        other => panic!("Expected Logic error, got {:?}", other),
    }
}

#[test]
fn fulfill_error_nul_byte_errstr_returns_error() {
    let mut future = make_wait_all();
    assert!(
        future
            .fulfill_error(libc::ENOENT, Some("bad\0str"))
            .is_err()
    );
}

// =========================================================================
// fatal_error / check_error
// =========================================================================

#[test]
fn fatal_error_with_errstr_then_check_error_returns_err() {
    let mut future = make_wait_all();
    future.fatal_error(libc::EPERM, Some("fatal")).unwrap();
    assert!(future.check_error().is_err());
}

#[test]
fn fatal_error_without_errstr_then_check_error_returns_err() {
    let mut future = make_wait_all();
    future.fatal_error(libc::EPERM, None).unwrap();
    assert!(future.check_error().is_err());
}

#[test]
fn fatal_error_nul_byte_errstr_returns_error() {
    let mut future = make_wait_all();
    assert!(future.fatal_error(libc::EPERM, Some("bad\0str")).is_err());
}

// =========================================================================
// continue_with_error
// =========================================================================

#[test]
fn continue_with_error_without_errstr_succeeds() {
    let mut future = make_wait_all();
    assert!(future.continue_with_error(libc::ENOENT, None).is_ok());
}

#[test]
fn continue_with_error_with_errstr_succeeds() {
    let mut future = make_wait_all();
    assert!(
        future
            .continue_with_error(libc::ENOENT, Some("error"))
            .is_ok()
    );
}

#[test]
fn continue_with_error_nul_byte_errstr_returns_error() {
    let mut future = make_wait_all();
    assert!(
        future
            .continue_with_error(libc::ENOENT, Some("bad\0str"))
            .is_err()
    );
}

// =========================================================================
// fulfill_with
// =========================================================================

#[test]
fn fulfill_with_succeeds() {
    let mut future = make_wait_all();
    let mut other = FluxFuture::new(|_| {}).unwrap();
    other.fulfill(None::<Box<()>>).unwrap();
    assert!(future.fulfill_with(&other).is_ok());
}

// =========================================================================
// fulfill_next
// =========================================================================

#[test]
fn fulfill_next_on_non_streaming_future_returns_false() {
    // Non-streaming futures return EINVAL from flux_future_fulfill_next,
    // which the wrapper maps to Ok(false).
    let mut future = make_wait_all();
    let result = future.fulfill_next(Box::new(42u32)).unwrap();
    assert!(!result);
}

#[test]
fn fulfill_next_failure_does_not_leak_the_result() {
    // Flux does not adopt the result when there is no next future to fulfill
    let drops = Arc::new(AtomicUsize::new(0));
    let mut future = make_wait_all();
    let result = future.fulfill_next(Box::new(DropCounter(drops.clone())));
    assert!(!result.unwrap());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn fulfill_next_success_transfers_result_and_contains_destructor_panic() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (future, _reactor) = make_future_with_reactor();
    let mut prev = future.clone();
    // SAFETY: the predecessor has no surviving alias when the successor is dropped.
    let next = unsafe { future.and_then(|_| {}) }.unwrap();
    assert!(
        prev.fulfill_next(Box::new(PanicOnDrop(drops.clone())))
            .unwrap()
    );
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(prev);
    drop(next);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

// =========================================================================
// wait_for
// =========================================================================

#[test]
fn wait_for_zero_timeout_on_unfulfilled_child_returns_false() {
    // An empty wait_all with one unfulfilled child can never complete,
    // so wait_for(0.0) reliably times out.
    let future = make_wait_all_with_child("pending");
    assert!(!future.wait_for(0.0).unwrap());
}

#[test]
fn wait_for_zero_timeout_on_fulfilled_future_returns_true() {
    let mut future = make_wait_all();
    future.fulfill(Some(Box::new(42u32))).unwrap();
    assert!(future.wait_for(0.0).unwrap());
}

// =========================================================================
// FluxFuture::and_then / or_then / chain / continue_with_future
// =========================================================================

#[test]
fn and_then_runs_on_success_and_fulfills_next_future() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_in_cb = calls.clone();
    let (future, mut reactor) = make_future_with_reactor();
    let prev_ptr = future.c_future.as_mut_ptr();
    // SAFETY: the returned successor is retained through callback execution.
    let mut next = unsafe {
        future.and_then(move |_prev: &mut BorrowedFluxFuture<'_>| {
            calls_in_cb.fetch_add(1, Ordering::SeqCst);
        })
    }
    .unwrap();
    next.then(-1.0, |_f: &mut BorrowedFluxFuture<'_>| {})
        .unwrap();

    // Fulfill the previous future through a second reference to it
    unsafe { flux_future_incref(prev_ptr) };
    let mut prev = unsafe { FluxFuture::from_ptr(prev_ptr) }.unwrap();
    prev.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(next.check_error().is_ok());
}

#[test]
fn and_then_is_skipped_on_error_and_error_propagates() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_in_cb = calls.clone();
    let (future, mut reactor) = make_future_with_reactor();
    let prev_ptr = future.c_future.as_mut_ptr();
    // SAFETY: the returned successor is retained through callback execution.
    let mut next = unsafe {
        future.and_then(move |_prev: &mut BorrowedFluxFuture<'_>| {
            calls_in_cb.fetch_add(1, Ordering::SeqCst);
        })
    }
    .unwrap();
    next.then(-1.0, |_f: &mut BorrowedFluxFuture<'_>| {})
        .unwrap();

    unsafe { flux_future_incref(prev_ptr) };
    let mut prev = unsafe { FluxFuture::from_ptr(prev_ptr) }.unwrap();
    prev.fulfill_error(libc::EPROTO, Some("boom")).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(next.check_error().is_err());
}

#[test]
fn or_then_runs_on_error() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_in_cb = calls.clone();
    let (future, mut reactor) = make_future_with_reactor();
    let prev_ptr = future.c_future.as_mut_ptr();
    // SAFETY: the returned successor is retained through callback execution.
    let mut next = unsafe {
        future.or_then(move |_prev: &mut BorrowedFluxFuture<'_>| {
            calls_in_cb.fetch_add(1, Ordering::SeqCst);
        })
    }
    .unwrap();
    next.then(-1.0, |_f: &mut BorrowedFluxFuture<'_>| {})
        .unwrap();

    unsafe { flux_future_incref(prev_ptr) };
    let mut prev = unsafe { FluxFuture::from_ptr(prev_ptr) }.unwrap();
    prev.fulfill_error(libc::EPROTO, None).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn chain_with_both_callbacks_shares_one_next_future_and_frees_each_closure_once() {
    // Flux hands back the same "next" future when both and_then and or_then are used on one
    // future. The old implementation wrapped that single reference twice (double free).
    let drops = Arc::new(AtomicUsize::new(0));
    let ok_guard = DropCounter(drops.clone());
    let err_guard = DropCounter(drops.clone());
    let (future, mut reactor) = make_future_with_reactor();
    let prev_ptr = future.c_future.as_mut_ptr();
    // SAFETY: the successor stays alive through callback dispatch; no predecessor alias survives
    // after the callback reactor turn below.
    let mut next = unsafe {
        future.chain(
            Some(Box::new(move |_p: &mut BorrowedFluxFuture<'_>| {
                let _keep = &ok_guard;
            })),
            Some(Box::new(move |_p: &mut BorrowedFluxFuture<'_>| {
                let _keep = &err_guard;
            })),
        )
    }
    .unwrap();
    next.then(-1.0, |_f: &mut BorrowedFluxFuture<'_>| {})
        .unwrap();

    unsafe { flux_future_incref(prev_ptr) };
    let mut prev = unsafe { FluxFuture::from_ptr(prev_ptr) }.unwrap();
    prev.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    drop(prev);
    drop(next);
    assert_eq!(
        drops.load(Ordering::SeqCst),
        2,
        "each closure must be freed exactly once"
    );
}

#[test]
fn chain_closures_are_freed_when_the_chain_is_dropped_without_firing() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let (future, _reactor) = make_future_with_reactor();
    // SAFETY: the predecessor is consumed and has no aliases; dropping the successor destroys
    // both ends without leaving an independently-live predecessor callback target.
    let next = unsafe {
        future.and_then(move |_p: &mut BorrowedFluxFuture<'_>| {
            let _keep = &guard;
        })
    }
    .unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(next);
    assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "closure leaked because the chain was dropped before firing"
    );
}

#[test]
fn chain_without_callbacks_is_rejected_and_keeps_the_future_usable() {
    let (future, _reactor) = make_future_with_reactor();
    // SAFETY: no chain is installed because the call rejects the empty callback set.
    assert!(unsafe { future.chain(None, None) }.is_err());
}

#[test]
fn chain_rejects_future_with_active_async_bridge() {
    let (future, mut reactor) = make_future_with_reactor();
    let mut producer = future.clone();
    let chain_alias = future.clone();
    let mut async_future = AsyncFluxFuture::new(future).unwrap();
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(
        Pin::new(&mut async_future).poll(&mut context),
        Poll::Pending
    ));

    assert!(matches!(
        unsafe { chain_alias.and_then(|_| {}) },
        Err(FluxError::Logic(_))
    ));
    producer.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert!(matches!(
        Pin::new(&mut async_future).poll(&mut context),
        Poll::Ready(_)
    ));
}

#[test]
fn async_bridge_and_then_reject_a_future_already_claimed_by_chain() {
    let (future, _reactor) = make_future_with_reactor();
    let alias = future.clone();
    let mut then_alias = future.clone();
    // SAFETY: the predecessor has no surviving alias when the successor is dropped.
    let next = unsafe { future.and_then(|_| {}) }.unwrap();

    assert!(matches!(
        AsyncFluxFuture::new(alias),
        Err(FluxError::Logic(_))
    ));
    assert!(matches!(
        then_alias.then(-1.0, |_| {}),
        Err(FluxError::Logic(_))
    ));
    assert!(next.check_error().is_ok());
}

#[test]
fn collective_child_rejects_active_async_bridge() {
    let (future, _reactor) = make_future_with_reactor();
    let child_alias = future.clone();
    let async_future = AsyncFluxFuture::new(future).unwrap();
    let mut children = HashMap::new();
    children.insert("child".to_string(), child_alias);

    assert!(matches!(
        unsafe { create_wait_all_future(children) },
        Err(FluxError::Logic(_))
    ));
    drop(async_future);
}

#[test]
fn async_bridge_rejects_collective_child_future() {
    let child = make_wait_all();
    let child_alias = child.clone();
    let mut children = HashMap::new();
    children.insert("child".to_string(), child);
    let collective = unsafe { create_wait_all_future(children).unwrap() };

    assert!(matches!(
        AsyncFluxFuture::new(child_alias.clone()),
        Err(FluxError::Logic(_))
    ));
    drop(child_alias);
    drop(collective);
}

#[test]
fn fulfilled_with_future_inherits_chain_marker_and_rejects_aliasing_chain() {
    let (mut source, _reactor) = make_future_with_reactor();
    let (mut follower, _other_reactor) = make_future_with_reactor();
    source.fulfill(None::<Box<()>>).unwrap();
    // `fulfill_with` requires an already-fulfilled source. Keep an alias only through this
    // rejection check; it is dropped before the source successor below.
    let source_alias = source.clone();
    // SAFETY: the source successor is retained and the alias is dropped before it.
    let source_next = unsafe { source.and_then(|_| {}) }.unwrap();
    follower.fulfill_with(&source_alias).unwrap();

    // Flux exposes the source's `flux::chained` marker through this fulfilled-with future.
    // Chaining the follower must be rejected rather than reusing the source's raw successor.
    assert!(matches!(
        unsafe { follower.and_then(|_| {}) },
        Err(FluxError::Logic(_))
    ));
    assert!(source_next.check_error().is_ok());
    drop(source_alias);
}

#[test]
fn chain_rejects_a_second_claim_through_a_future_clone() {
    let (future, _reactor) = make_future_with_reactor();
    let second_reference = future.clone();
    // SAFETY: the predecessor has no surviving alias when the successor is dropped.
    let next = unsafe { future.and_then(|_| {}) }.unwrap();

    assert!(matches!(
        unsafe { second_reference.clone().and_then(|_| {}) },
        Err(FluxError::Logic(_))
    ));
    drop(second_reference);
    // Rejecting another chain must not damage the first chain's successor.
    assert!(next.check_error().is_ok());
}

#[test]
fn continue_with_future_fulfills_next_with_the_intermediate_result() {
    let (future, mut reactor) = make_future_with_reactor();
    let prev_ptr = future.c_future.as_mut_ptr();
    let reactor_for_cb = reactor.clone();
    let successor_keepalive = Rc::new(RefCell::new(None));
    let successor_keepalive_in_cb = Rc::clone(&successor_keepalive);
    // SAFETY: the successor is retained until after both reactor turns complete.
    let mut next = unsafe {
        future.and_then(move |prev: &mut BorrowedFluxFuture<'_>| {
            // Create an intermediate future that is already fulfilled, and continue with it.
            // Keep another reference until Flux has run the raw-successor callback.
            let mut intermediate = FluxFuture::new(|_| {}).unwrap();
            intermediate.set_reactor(&reactor_for_cb).unwrap();
            intermediate
                .fulfill_error(libc::ENOENT, Some("from intermediate"))
                .unwrap();
            *successor_keepalive_in_cb.borrow_mut() = Some(intermediate.clone());
            // SAFETY: `next` is retained until Flux invokes the raw-successor callback, and
            // this intermediate has no registered continuation slot.
            prev.continue_with_future(intermediate).unwrap();
        })
    }
    .unwrap();
    next.then(-1.0, |_f: &mut BorrowedFluxFuture<'_>| {})
        .unwrap();

    unsafe { flux_future_incref(prev_ptr) };
    let mut prev = unsafe { FluxFuture::from_ptr(prev_ptr) }.unwrap();
    prev.fulfill(None::<Box<()>>).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    reactor.run(ReactorFlags::NOWAIT).unwrap();

    assert!(next.check_error().is_err());
    drop(successor_keepalive.borrow_mut().take());
}

#[test]
fn then_callback_panic_with_handle_backed_future_is_contained() {
    // With a handle associated, the panic is reported through `flux_log_error` on that
    // handle instead of stderr. The important property is that it is still contained.
    with_handle(|h| {
        let mut reactor = h.get_reactor().unwrap().to_owned().unwrap();
        let mut future = FluxFuture::new(|_| {}).unwrap();
        future.set_reactor(&reactor).unwrap();
        future.set_flux(h);
        future
            .then(-1.0, |_f: &mut BorrowedFluxFuture<'_>| {
                panic!("intentional panic with a handle");
            })
            .unwrap();
        future.fulfill(None::<Box<()>>).unwrap();
        assert!(reactor.run(ReactorFlags::NOWAIT).is_ok());
    });
}

#[test]
fn initializer_panic_is_contained_in_then_and_wait_contexts() {
    use crate::handle::{FluxHandle, HandleFlags};

    for wait_context in [false, true] {
        let handle = FluxHandle::new_from_str_uri("", HandleFlags::NONE).unwrap();
        let called = Rc::new(Cell::new(false));
        let called_in_init = called.clone();
        let mut future = FluxFuture::new(move |future| {
            called_in_init.set(true);
            future.fulfill(None::<Box<()>>).unwrap();
            panic!("intentional initializer panic");
        })
        .unwrap();
        future.set_flux(&handle);
        // The future retains the associated handle even after the caller drops theirs.
        drop(handle);

        if wait_context {
            assert!(future.wait_for(1.0).unwrap());
        } else {
            future.then(-1.0, |_| {}).unwrap();
        }
        assert!(called.get());
        assert!(future.get().is_ok());
    }
}
