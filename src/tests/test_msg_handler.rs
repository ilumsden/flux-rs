use crate::flux_ptr_management::{AsFluxPtr, BorrowFluxPtrNoArgs, FromFluxPtrNoArgs};
use crate::handle::FluxHandle;
use crate::msg::{MessageMatch, MessageRolemask, MessageType};
use crate::msg_handler::{MsgHandler, MsgHandlerSpec, add_handler_vec};
use crate::tests::common::with_handle;

// =========================================================================
// Helpers
// =========================================================================

/// Build a minimal started handler on the shared handle.
fn make_handler(handle: &FluxHandle) -> MsgHandler {
    let matcher = MessageMatch::new(Some(MessageType::REQUEST), None, Some("test.*")).unwrap();
    MsgHandler::new(handle, matcher, Box::new(|_, _, _| {})).unwrap()
}

// =========================================================================
// MsgHandler::new
// =========================================================================

#[test]
fn new_with_request_type_and_glob_succeeds() {
    with_handle(|h| {
        let matcher =
            MessageMatch::new(Some(MessageType::REQUEST), None, Some("test.topic")).unwrap();
        assert!(MsgHandler::new(h, matcher, Box::new(|_, _, _| {})).is_ok());
    });
}

#[test]
fn new_with_event_type_succeeds() {
    with_handle(|h| {
        let matcher =
            MessageMatch::new(Some(MessageType::EVENT), None, Some("test.event")).unwrap();
        assert!(MsgHandler::new(h, matcher, Box::new(|_, _, _| {})).is_ok());
    });
}

#[test]
fn new_with_any_type_and_no_glob_succeeds() {
    with_handle(|h| {
        let matcher = MessageMatch::new(Some(MessageType::ANY), None, None).unwrap();
        assert!(MsgHandler::new(h, matcher, Box::new(|_, _, _| {})).is_ok());
    });
}

#[test]
fn new_with_matchtag_succeeds() {
    with_handle(|h| {
        let matcher = MessageMatch::new(Some(MessageType::RESPONSE), Some(42), None).unwrap();
        assert!(MsgHandler::new(h, matcher, Box::new(|_, _, _| {})).is_ok());
    });
}

#[test]
fn new_keeps_the_callback_cell_alive_with_the_handler() {
    with_handle(|h| {
        let handler = make_handler(h);
        assert!(
            handler._cell.is_some(),
            "MsgHandler::new should keep a reference to the callback state"
        );
    });
}

// =========================================================================
// start / stop
// =========================================================================

#[test]
fn start_on_new_handler_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.start();
    });
}

#[test]
fn stop_after_start_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.start();
        handler.stop();
    });
}

#[test]
fn stop_without_prior_start_succeeds() {
    // flux_msg_handler_stop on an unstarted handler is a safe no-op.
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.stop();
    });
}

#[test]
fn start_stop_start_cycle_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.start();
        handler.stop();
        handler.start();
    });
}

#[test]
fn double_start_is_idempotent() {
    // flux_msg_handler_start is idempotent; calling it twice should not error.
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.start();
        handler.start();
    });
}

#[test]
fn double_stop_is_idempotent() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.start();
        handler.stop();
        handler.stop();
    });
}

// =========================================================================
// allow_rolemask / deny_rolemask
// =========================================================================

#[test]
fn allow_rolemask_owner_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.allow_rolemask(MessageRolemask::OWNER);
    });
}

#[test]
fn allow_rolemask_all_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.allow_rolemask(MessageRolemask::ALL);
    });
}

#[test]
fn allow_rolemask_none_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.allow_rolemask(MessageRolemask::NONE);
    });
}

#[test]
fn deny_rolemask_user_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.deny_rolemask(MessageRolemask::USER);
    });
}

#[test]
fn deny_rolemask_owner_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.deny_rolemask(MessageRolemask::OWNER);
    });
}

#[test]
fn allow_then_deny_same_rolemask_succeeds() {
    with_handle(|h| {
        let mut handler = make_handler(h);
        handler.allow_rolemask(MessageRolemask::USER);
        handler.deny_rolemask(MessageRolemask::USER);
    });
}

// =========================================================================
// BorrowFluxPtr / FromFluxPtr
// =========================================================================

#[test]
fn borrow_ptr_produces_non_owning_handler() {
    with_handle(|h| {
        let handler = make_handler(h);
        let ptr = handler.as_mut_ptr();
        let borrowed = unsafe { MsgHandler::borrow_ptr(ptr) }.unwrap();
        assert!(
            !borrowed.c_handler.is_owned(),
            "borrow_ptr should produce a non-owning MsgHandler"
        );
        // `handler` outlives `borrowed`, so ptr remains valid through this scope.
    });
}

#[test]
fn borrow_ptr_does_not_own_callback_state() {
    with_handle(|h| {
        let handler = make_handler(h);
        let ptr = handler.as_mut_ptr();
        let borrowed = unsafe { MsgHandler::borrow_ptr(ptr) }.unwrap();
        assert!(
            borrowed._cell.is_none(),
            "a borrowed handler must not own the callback state"
        );
    });
}

#[test]
fn borrowed_handler_can_start_and_stop() {
    with_handle(|h| {
        let handler = make_handler(h);
        let ptr = handler.as_mut_ptr();
        let mut borrowed = unsafe { MsgHandler::borrow_ptr(ptr) }.unwrap();
        borrowed.start();
        borrowed.stop();
    });
}

#[test]
fn borrow_ptr_null_returns_logic_error() {
    let result = unsafe { MsgHandler::borrow_ptr(std::ptr::null_mut()) };
    assert!(result.is_err());
}

#[test]
fn from_ptr_null_returns_logic_error() {
    let result = unsafe { MsgHandler::from_ptr(std::ptr::null_mut()) };
    assert!(result.is_err());
}

// =========================================================================
// AsFluxPtr / IntoFluxPtr
// =========================================================================

#[test]
fn as_mut_ptr_returns_non_null() {
    with_handle(|h| {
        let handler = make_handler(h);
        assert!(!handler.as_mut_ptr().is_null());
    });
}

#[test]
fn as_mut_ptr_is_stable_across_calls() {
    with_handle(|h| {
        let handler = make_handler(h);
        let ptr1 = handler.as_mut_ptr();
        let ptr2 = handler.as_mut_ptr();
        assert_eq!(ptr1, ptr2);
    });
}

// =========================================================================
// MsgHandlerSpec / add_handler_vec
// =========================================================================

#[test]
fn msg_handler_spec_new_stores_fields() {
    let spec = MsgHandlerSpec::new(
        MessageType::REQUEST,
        "test.topic",
        |_, _, _| {},
        MessageRolemask::OWNER,
    );
    assert_eq!(spec.typemask, MessageType::REQUEST);
    assert_eq!(spec.topic_glob, "test.topic");
    assert_eq!(spec.rolemask, MessageRolemask::OWNER);
}

#[test]
fn msg_handler_spec_as_msg_match_succeeds() {
    let spec = MsgHandlerSpec::new(
        MessageType::REQUEST,
        "test.topic",
        |_, _, _| {},
        MessageRolemask::OWNER,
    );
    assert!(spec.as_msg_match().is_ok());
}

#[test]
fn add_handler_vec_with_valid_specs_succeeds() {
    with_handle(|h| {
        let specs = vec![
            MsgHandlerSpec::new(
                MessageType::REQUEST,
                "svc.method1",
                |_, _, _| {},
                MessageRolemask::OWNER,
            ),
            MsgHandlerSpec::new(
                MessageType::REQUEST,
                "svc.method2",
                |_, _, _| {},
                MessageRolemask::OWNER,
            ),
        ];
        let handlers = add_handler_vec(h, specs, None);
        assert!(handlers.is_ok());
        assert_eq!(handlers.unwrap().len(), 2);
    });
}

#[test]
fn add_handler_vec_with_valid_specs_and_service_name_succeeds() {
    with_handle(|h| {
        let specs = vec![
            MsgHandlerSpec::new(
                MessageType::REQUEST,
                "method1",
                |_, _, _| {},
                MessageRolemask::OWNER,
            ),
            MsgHandlerSpec::new(
                MessageType::REQUEST,
                "method2",
                |_, _, _| {},
                MessageRolemask::OWNER,
            ),
        ];
        let handlers = add_handler_vec(h, specs, Some("svc"));
        assert!(handlers.is_ok());
        assert_eq!(handlers.unwrap().len(), 2);
    });
}

#[test]
fn add_handler_vec_with_nul_byte_topic_returns_error() {
    with_handle(|h| {
        let specs = vec![MsgHandlerSpec::new(
            MessageType::REQUEST,
            "bad\0topic",
            |_, _, _| {},
            MessageRolemask::OWNER,
        )];
        assert!(add_handler_vec(h, specs, None).is_err());
    });
}

#[test]
fn add_handler_vec_empty_specs_returns_empty_vec() {
    with_handle(|h| {
        let handlers = add_handler_vec(h, std::iter::empty::<MsgHandlerSpec>(), None).unwrap();
        assert!(handlers.is_empty());
    });
}

#[test]
fn add_handler_vec_handlers_are_started() {
    // Handlers returned by add_handler_vec should already be started.
    // Calling stop() immediately should succeed (not panic or error).
    with_handle(|h| {
        let specs = vec![MsgHandlerSpec::new(
            MessageType::REQUEST,
            "svc.started",
            |_, _, _| {},
            MessageRolemask::OWNER,
        )];
        let mut handlers = add_handler_vec(h, specs, None).unwrap();
        handlers[0].stop();
    });
}

// =========================================================================
// Callback invocation
// =========================================================================
// Exercise both direct trampoline dispatch and real requests through the reactor.

// =========================================================================
// Callback ownership
//
// Flux holds a raw pointer to the callback state for as long as the handler is
// registered, and a callback can run any number of times. These tests deliver real
// requests through the handle's own message queue and drive the reactor.
// =========================================================================

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::handle::HandleFlags;
use crate::msg::Message;
use crate::reactor::{Reactor, ReactorFlags};
use crate::request::Request;

/// Increments a shared counter when dropped, to observe when a closure is freed.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A private handle (with its own reactor) so that tests can drive its queue without
/// interfering with the shared handle used by other tests.
fn private_handle() -> (FluxHandle, Reactor) {
    let mut handle = FluxHandle::new_from_str_uri("", HandleFlags::NONE).unwrap();
    let reactor = Reactor::new().unwrap();
    handle.set_reactor(&reactor).unwrap();
    (handle, reactor)
}

/// Deliver a request for `topic` to `handle`'s own dispatcher.
fn deliver_request(handle: &FluxHandle, topic: &str) {
    let mut req = Request::encode(topic, b"").unwrap();
    req.msg
        .set_cred(
            unsafe { libc::getuid() },
            crate::msg::MessageRolemask::OWNER,
        )
        .unwrap();
    handle
        .requeue(Message::from(req), HandleFlags::from_bits_retain(2))
        .unwrap();
}

fn request_matcher(topic: &str) -> MessageMatch {
    MessageMatch::new(Some(MessageType::REQUEST), None, Some(topic)).unwrap()
}

#[test]
fn callback_receives_borrowed_message_and_can_explicitly_retain_it() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let (handle, _reactor) = private_handle();
    let saved = Rc::new(RefCell::new(None));
    let saved_in_cb = saved.clone();
    let handler = MsgHandler::new(
        &handle,
        request_matcher("own.test"),
        Box::new(move |_, _, msg| {
            *saved_in_cb.borrow_mut() = Some((
                msg.c_msg.is_owned(),
                msg.to_owned(),
                msg.try_clone().unwrap(),
            ));
        }),
    )
    .unwrap();
    let mut msg = Message::new(MessageType::REQUEST).unwrap();
    msg.set_topic("own.test").unwrap();
    msg.set_payload(b"payload").unwrap();
    let original_ptr = msg.as_mut_ptr();
    crate::msg_handler::msg_handler_trampoline(
        handle.as_mut_ptr(),
        handler.as_mut_ptr(),
        original_ptr,
        handler._cell.as_ref().unwrap().as_arg(),
    );
    let (was_owned, retained, copied) = saved.borrow_mut().take().unwrap();
    assert!(!was_owned);
    assert_eq!(retained.as_mut_ptr(), original_ptr);
    assert_ne!(copied.as_mut_ptr(), original_ptr);
    drop(msg);
    assert_eq!(retained.get_payload().unwrap(), b"payload");
    assert_eq!(copied.get_payload().unwrap(), b"payload");
}

#[test]
fn callback_runs_once_per_matching_message() {
    let (handle, mut reactor) = private_handle();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_in_cb = calls.clone();
    let mut handler = MsgHandler::new(
        &handle,
        request_matcher("own.test"),
        Box::new(move |_, _, _| {
            calls_in_cb.fetch_add(1, Ordering::SeqCst);
        }),
    )
    .unwrap();
    handler.allow_rolemask(MessageRolemask::OWNER);
    handler.start();

    for expected in 1..=3 {
        deliver_request(&handle, "own.test");
        reactor.run(ReactorFlags::NOWAIT).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), expected);
    }
}

#[test]
fn callback_state_is_freed_exactly_once_with_the_handler() {
    let (handle, mut reactor) = private_handle();
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let mut handler = MsgHandler::new(
        &handle,
        request_matcher("own.test"),
        Box::new(move |_, _, _| {
            let _keep = &guard;
        }),
    )
    .unwrap();
    handler.start();
    deliver_request(&handle, "own.test");
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(handler);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn handler_may_be_destroyed_by_its_own_callback() {
    // A request handler that releases the last owner of its handler while it is still
    // executing. C frees the handler immediately, so the closure it is running must be
    // kept alive by the trampoline rather than by the (now destroyed) wrapper.
    let (handle, mut reactor) = private_handle();
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let after_drop = Arc::new(AtomicUsize::new(0));
    let after_drop_in_cb = after_drop.clone();

    use std::cell::RefCell;
    use std::rc::Rc;

    let slot: Rc<RefCell<Option<MsgHandler>>> = Rc::new(RefCell::new(None));
    let slot_in_cb = slot.clone();
    let mut handler = MsgHandler::new(
        &handle,
        request_matcher("own.test"),
        Box::new(move |_, mut borrowed_handler, _| {
            // Destroy the handler that is currently running this closure
            drop(slot_in_cb.borrow_mut().take());
            // Safe methods on the callback's borrowed wrapper must not touch the freed C
            // handler after its last owner is gone.
            borrowed_handler.start();
            borrowed_handler.stop();
            borrowed_handler.allow_rolemask(MessageRolemask::OWNER);
            borrowed_handler.deny_rolemask(MessageRolemask::OWNER);
            assert!(borrowed_handler.as_mut_ptr().is_null());
            // The captured state must still be usable after that
            let _keep = &guard;
            after_drop_in_cb.fetch_add(1, Ordering::SeqCst);
        }),
    )
    .unwrap();
    handler.allow_rolemask(MessageRolemask::OWNER);
    handler.start();
    *slot.borrow_mut() = Some(handler);

    deliver_request(&handle, "own.test");
    reactor.run(ReactorFlags::NOWAIT).unwrap();

    assert_eq!(after_drop.load(Ordering::SeqCst), 1);
    assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "the closure must be freed once, after the invocation that destroyed it"
    );
}

#[test]
fn panic_in_callback_is_contained_and_handler_keeps_working() {
    let (handle, mut reactor) = private_handle();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_in_cb = calls.clone();
    let mut handler = MsgHandler::new(
        &handle,
        request_matcher("own.test"),
        Box::new(move |_, _, _| {
            if calls_in_cb.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("intentional panic in message handler");
            }
        }),
    )
    .unwrap();
    handler.allow_rolemask(MessageRolemask::OWNER);
    handler.start();

    deliver_request(&handle, "own.test");
    assert!(reactor.run(ReactorFlags::NOWAIT).is_ok());
    deliver_request(&handle, "own.test");
    assert!(reactor.run(ReactorFlags::NOWAIT).is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn reentrant_invocation_is_refused_instead_of_aliasing_the_closure() {
    // If the callback runs the reactor and the same handler matches again, a second `&mut`
    // to the closure would be undefined behavior. The message is dropped and logged instead.
    let (handle, reactor) = private_handle();
    let depth = Arc::new(AtomicUsize::new(0));
    let max_depth = Arc::new(AtomicUsize::new(0));
    let (depth_in_cb, max_depth_in_cb) = (depth.clone(), max_depth.clone());
    let handle_in_cb = handle.clone();
    let mut reactor_in_cb = reactor.clone();
    let mut handler = MsgHandler::new(
        &handle,
        request_matcher("own.test"),
        Box::new(move |_, _, _| {
            let now = depth_in_cb.fetch_add(1, Ordering::SeqCst) + 1;
            max_depth_in_cb.fetch_max(now, Ordering::SeqCst);
            // Queue another matching request and run the reactor from inside the callback
            deliver_request(&handle_in_cb, "own.test");
            let _ = reactor_in_cb.run(ReactorFlags::NOWAIT);
            depth_in_cb.fetch_sub(1, Ordering::SeqCst);
        }),
    )
    .unwrap();
    handler.allow_rolemask(MessageRolemask::OWNER);
    handler.start();

    deliver_request(&handle, "own.test");
    let mut reactor = reactor;
    reactor.run(ReactorFlags::NOWAIT).unwrap();
    assert_eq!(
        max_depth.load(Ordering::SeqCst),
        1,
        "the callback must never run nested inside itself"
    );
}
