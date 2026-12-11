use std::collections::HashMap;

use flux_sys::core::flux_future_t;

use crate::flux_ptr_management::Owned;
use crate::future::async_future::AsyncFluxFuture;
use crate::future::sync_future::{FluxFuture, create_wait_all_future, create_wait_any_future};
use crate::tests::common::with_handle;

// =========================================================================
// Helpers
// =========================================================================

fn make_wait_all() -> FluxFuture {
    // No child futures or aliases exist in this empty collective.
    unsafe { create_wait_all_future::<Owned<flux_future_t>>(HashMap::new()) }
        .expect("Failed to create empty wait_all future")
}

fn make_wait_any() -> FluxFuture {
    // No child futures or aliases exist in this empty collective.
    unsafe { create_wait_any_future::<Owned<flux_future_t>>(HashMap::new()) }
        .expect("Failed to create empty wait_any future")
}

// =========================================================================
// AsyncFluxFuture::new
//
// flux_future_then requires a reactor to be attached to the future.
// All construction tests use with_handle to obtain a live reactor and call
// set_reactor before constructing AsyncFluxFuture.
//
// These tests only verify construction — they do NOT await the future.
// Awaiting requires a live reactor thread; see the tokio/smol sections below.
// =========================================================================

#[test]
fn new_with_wait_all_future_succeeds() {
    with_handle(|h| {
        let reactor = h.get_reactor().unwrap();
        let mut future = make_wait_all();
        future.set_reactor(&reactor).unwrap();
        assert!(AsyncFluxFuture::new(future).is_ok());
    });
}

#[test]
fn new_with_wait_any_future_succeeds() {
    with_handle(|h| {
        let reactor = h.get_reactor().unwrap();
        let mut future = make_wait_any();
        future.set_reactor(&reactor).unwrap();
        assert!(AsyncFluxFuture::new(future).is_ok());
    });
}

#[test]
fn new_with_sync_future_new_succeeds() {
    // FluxFuture::new produces a future with an init callback — verify
    // AsyncFluxFuture can wrap it without error.
    with_handle(|h| {
        let reactor = h.get_reactor().unwrap();
        let mut future = FluxFuture::new(|_| {}).unwrap();
        future.set_reactor(&reactor).unwrap();
        assert!(AsyncFluxFuture::new(future).is_ok());
    });
}

#[test]
fn new_returns_ok_for_to_owned_future() {
    // to_owned() upgrades lifetime to 'static — the resulting future must
    // also be wrappable.
    with_handle(|h| {
        let reactor = h.get_reactor().unwrap();
        let base = make_wait_all();
        let mut owned = base.to_owned().unwrap();
        owned.set_reactor(&reactor).unwrap();
        assert!(AsyncFluxFuture::new(owned).is_ok());
    });
}

#[test]
fn new_returns_ok_for_cloned_future() {
    with_handle(|h| {
        let reactor = h.get_reactor().unwrap();
        let base = make_wait_all();
        let mut cloned = base.clone();
        cloned.set_reactor(&reactor).unwrap();
        // Both the original and clone can be independently wrapped.
        let mut base2 = make_wait_all();
        base2.set_reactor(&reactor).unwrap();
        assert!(AsyncFluxFuture::new(base2).is_ok());
        assert!(AsyncFluxFuture::new(cloned).is_ok());
    });
}

// =========================================================================
// Drop safety
//
// Dropping an AsyncFluxFuture before the callback fires must not panic or
// corrupt memory. The c_callback holds an Arc clone, so dropping _inner
// only decrements the Rust-side Arc; the C-side Arc is reclaimed in the
// callback if it fires later, or leaked if it never fires.
// =========================================================================

#[test]
fn drop_without_await_does_not_panic() {
    with_handle(|h| {
        let reactor = h.get_reactor().unwrap();
        let mut future = make_wait_all();
        future.set_reactor(&reactor).unwrap();
        let _af = AsyncFluxFuture::new(future).unwrap();
        // _af dropped here
    });
}

#[test]
fn drop_wait_any_without_await_does_not_panic() {
    with_handle(|h| {
        let reactor = h.get_reactor().unwrap();
        let mut future = make_wait_any();
        future.set_reactor(&reactor).unwrap();
        let _af = AsyncFluxFuture::new(future).unwrap();
    });
}

#[test]
fn multiple_constructions_do_not_panic() {
    // Construct and drop several AsyncFluxFuture objects to verify no
    // global state is corrupted between constructions.
    with_handle(|h| {
        let reactor = h.get_reactor().unwrap();
        for _ in 0..4 {
            let mut future = make_wait_all();
            future.set_reactor(&reactor).unwrap();
            let _af = AsyncFluxFuture::new(future).unwrap();
        }
    });
}

// =========================================================================
// Tokio integration tests
//
// These tests require the "tokio" feature and use TokioDriver to drive
// the Flux reactor via the polling file descriptor rather than a
// dedicated reactor thread.
// =========================================================================

#[cfg(feature = "tokio")]
mod tokio_tests {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::time::Duration;

    use super::*;
    use crate::async_driver::AsyncDriver;
    use crate::async_driver::TokioDriver;
    use crate::future::BorrowedFluxFuture;
    use crate::handle::{FluxHandle, HandleFlags};

    fn new_driver() -> TokioDriver {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let handle = FluxHandle::new_from_str_uri("", HandleFlags::NONE)
            .expect("Failed to open FluxHandle for AsyncFluxFuture tokio test");
        let mut driver = TokioDriver::new(runtime);
        driver.initialize(handle).unwrap();
        driver
    }

    fn attach_future(driver: &TokioDriver, mut future: FluxFuture) -> AsyncFluxFuture {
        let handle = driver.handle().unwrap();
        let reactor = handle.get_reactor().unwrap();
        future.set_reactor(&reactor).unwrap();
        AsyncFluxFuture::new(future).unwrap()
    }

    fn await_with_driver(mut driver: TokioDriver, future: AsyncFluxFuture) {
        let result = Rc::new(RefCell::new(None));
        let task_result = result.clone();
        let shutdown = driver.shutdown_token();
        let owner_thread = std::thread::current().id();
        driver.spawn_local(async move {
            let completed = tokio::time::timeout(Duration::from_secs(10), future).await;
            let on_owner_thread = owner_thread == std::thread::current().id();
            *task_result.borrow_mut() = Some((
                completed.is_ok_and(|future| future.get().is_ok()),
                on_owner_thread,
            ));
            shutdown.cancel();
        });
        driver.run().unwrap();
        assert_eq!(
            *result.borrow(),
            Some((true, true)),
            "Flux future failed, timed out, or ran on another thread"
        );
    }

    // ---- Construction within a Tokio runtime (no await) ----

    #[tokio::test]
    async fn new_succeeds_in_tokio_context() {
        with_handle(|h| {
            let reactor = h.get_reactor().unwrap();
            let mut future = make_wait_all();
            future.set_reactor(&reactor).unwrap();
            assert!(AsyncFluxFuture::new(future).is_ok());
        });
    }

    #[tokio::test]
    async fn drop_in_tokio_context_does_not_panic() {
        with_handle(|h| {
            let reactor = h.get_reactor().unwrap();
            let mut future = make_wait_all();
            future.set_reactor(&reactor).unwrap();
            let _af = AsyncFluxFuture::new(future).unwrap();
            // dropped here inside a tokio task — no await needed
        });
    }

    // ---- Actual await tests with TokioDriver ----

    #[test]
    fn await_empty_wait_all_completes_with_tokio_driver() {
        let driver = new_driver();
        let future = attach_future(&driver, make_wait_all());
        await_with_driver(driver, future);
    }

    /// A FluxFuture created with FluxFuture::new and an init callback that
    /// immediately fulfills the future should complete when awaited.
    /// The callback now receives &mut FluxFuture so it can call fulfill directly.
    #[test]
    fn await_flux_future_new_completes_with_tokio_driver() {
        let driver = new_driver();
        let callback_on_owner = Rc::new(Cell::new(false));
        let callback_thread = callback_on_owner.clone();
        let owner_thread = std::thread::current().id();
        let future = FluxFuture::new(move |f: &mut BorrowedFluxFuture<'_>| {
            callback_thread.set(owner_thread == std::thread::current().id());
            let _ = f.fulfill(None::<Box<()>>);
        })
        .unwrap();
        let future = attach_future(&driver, future);
        await_with_driver(driver, future);
        assert!(callback_on_owner.get(), "initializer ran on another thread");
    }

    #[test]
    fn drop_before_completion_with_tokio_driver_does_not_panic() {
        let mut driver = new_driver();
        let future = attach_future(&driver, make_wait_all());
        drop(future);

        let shutdown = driver.shutdown_token();
        driver.spawn_local(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            shutdown.cancel();
        });
        driver.run().unwrap();
    }
}

// =========================================================================
// Smol integration tests
//
// These tests require the "smol" feature and use SmolDriver to drive
// the Flux reactor via the polling file descriptor.
// The local executor and reactor are driven together on the owner thread.
// =========================================================================

#[cfg(feature = "smol")]
mod smol_tests {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::time::Duration;

    use super::*;
    use crate::async_driver::AsyncDriver;
    use crate::async_driver::{ShutdownToken, SmolDriver};
    use crate::future::BorrowedFluxFuture;
    use crate::handle::{FluxHandle, HandleFlags};

    fn new_driver() -> SmolDriver {
        let executor = smol::LocalExecutor::new();
        let handle = FluxHandle::new_from_str_uri("", HandleFlags::NONE)
            .expect("Failed to open FluxHandle for AsyncFluxFuture smol test");
        let mut driver = SmolDriver::new(executor);
        driver.initialize(handle).unwrap();
        driver
    }

    fn attach_future(driver: &SmolDriver, mut future: FluxFuture) -> AsyncFluxFuture {
        let handle = driver.handle().unwrap();
        let reactor = handle.get_reactor().unwrap();
        future.set_reactor(&reactor).unwrap();
        AsyncFluxFuture::new(future).unwrap()
    }

    fn await_with_driver(mut driver: SmolDriver, future: AsyncFluxFuture) {
        let result = Rc::new(RefCell::new(None));
        let task_result = result.clone();
        let shutdown = driver.shutdown_token();
        let owner_thread = std::thread::current().id();
        driver
            .spawn_local(async move {
                let completed = smol::future::or(async { Some(future.await) }, async {
                    smol::Timer::after(Duration::from_secs(10)).await;
                    None
                })
                .await;
                let on_owner_thread = owner_thread == std::thread::current().id();
                *task_result.borrow_mut() = Some((
                    completed.is_some_and(|future| future.get().is_ok()),
                    on_owner_thread,
                ));
                shutdown.cancel();
            })
            .detach();
        driver.run().unwrap();
        assert_eq!(
            *result.borrow(),
            Some((true, true)),
            "Flux future failed, timed out, or ran on another thread"
        );
    }

    // ---- Construction within smol context (no await) ----

    #[test]
    fn new_succeeds_in_smol_context() {
        with_handle(|h| {
            let reactor = h.get_reactor().unwrap();
            let mut future = make_wait_all();
            future.set_reactor(&reactor).unwrap();
            assert!(AsyncFluxFuture::new(future).is_ok());
        });
    }

    #[test]
    fn drop_in_smol_context_does_not_panic() {
        with_handle(|h| {
            let reactor = h.get_reactor().unwrap();
            let mut future = make_wait_all();
            future.set_reactor(&reactor).unwrap();
            let _af = AsyncFluxFuture::new(future).unwrap();
            // dropped here — no await
        });
    }

    // ---- Actual await tests with SmolDriver ----

    #[test]
    fn await_empty_wait_all_completes_with_smol_driver() {
        let driver = new_driver();
        let future = attach_future(&driver, make_wait_all());
        await_with_driver(driver, future);
    }

    /// A FluxFuture created with FluxFuture::new and an init callback that
    /// immediately fulfills the future should complete when awaited.
    /// The callback now receives &mut FluxFuture so it can call fulfill directly.
    #[test]
    fn await_flux_future_new_completes_with_smol_driver() {
        let driver = new_driver();
        let callback_on_owner = Rc::new(Cell::new(false));
        let callback_thread = callback_on_owner.clone();
        let owner_thread = std::thread::current().id();
        let future = FluxFuture::new(move |f: &mut BorrowedFluxFuture<'_>| {
            callback_thread.set(owner_thread == std::thread::current().id());
            let _ = f.fulfill(None::<Box<()>>);
        })
        .unwrap();
        let future = attach_future(&driver, future);
        await_with_driver(driver, future);
        assert!(callback_on_owner.get(), "initializer ran on another thread");
    }

    #[test]
    fn drop_before_completion_with_smol_driver_does_not_panic() {
        let mut driver = new_driver();
        let future = attach_future(&driver, make_wait_all());
        drop(future);

        let shutdown = driver.shutdown_token();
        driver
            .spawn_local(async move {
                smol::Timer::after(Duration::from_millis(100)).await;
                shutdown.cancel();
            })
            .detach();
        driver.run().unwrap();
    }
}
