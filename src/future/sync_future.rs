use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{CStr, CString, c_void};
use std::rc::Rc;

use flux_sys::core::{
    flux_future_and_then, flux_future_aux_get, flux_future_aux_set, flux_future_continue,
    flux_future_continue_error, flux_future_create, flux_future_destroy, flux_future_error_string,
    flux_future_fatal_error, flux_future_first_child, flux_future_fulfill,
    flux_future_fulfill_error, flux_future_fulfill_next, flux_future_fulfill_with, flux_future_get,
    flux_future_get_child, flux_future_get_flux, flux_future_get_reactor, flux_future_has_error,
    flux_future_incref, flux_future_next_child, flux_future_or_then, flux_future_push,
    flux_future_reset, flux_future_set_flux, flux_future_set_reactor, flux_future_t,
    flux_future_then, flux_future_wait_all_create, flux_future_wait_any_create,
    flux_future_wait_for, flux_reactor_t,
};

use crate::callback_store::{anchor_reactor, drop_boxed};
use crate::error::{FluxError, Result, flux_try};
use crate::flux_log_error;
use crate::flux_ptr_management::{
    AsFluxPtr, BorrowFluxPtr, BorrowFluxPtrNoArgs, Borrowed, FluxPtr, FromFluxPtr,
    FromFluxPtrNoArgs, IntoFluxPtr, Owned, PossiblyDroppablePtr, define_as_flux_ptr_body,
};
use crate::handle::{AuxThinPtrWrapper, BorrowedFluxHandle, FluxHandle};
use crate::reactor::{BorrowedReactor, Reactor};

/// The type of a Rust closure registered as a continuation on a future.
///
/// Flux keeps a continuation registered across `reset`, so a continuation on a future that
/// is fulfilled repeatedly (e.g., a streaming RPC) runs once per fulfillment. The closure is
/// therefore `FnMut` and is only ever borrowed by the C trampoline, never consumed. The
/// future passed to the closure is borrowed from the caller. Use `to_owned` on it to keep a
/// reference after the closure returns. A nested reactor run may re-enter the same callback;
/// such an invocation is skipped while the callback is already running.
pub type FutureContinuation = Box<dyn FnMut(&mut BorrowedFluxFuture<'_>) + 'static>;

/// Aux storage key for the continuations (`then`, `and_then`, `or_then`) registered on a future.
const CONTINUATIONS_AUX_KEY: &CStr = c"flux.rust.future_continuations";
/// Aux storage key for the closure passed to `FluxFuture::new`.
const INIT_AUX_KEY: &CStr = c"flux.rust.future_init_callback";
/// Aux storage key for the reactor reference taken by `set_reactor`.
const REACTOR_AUX_KEY: &CStr = c"flux.rust.future_reactor";
/// Aux storage key marking a future whose single continuation slot has been claimed by a
/// chain, a collective parent, or a Rust `then` registration.
const CHAIN_AUX_KEY: &CStr = c"flux.rust.future_chain";
/// Flux's own marker for an already-chained composite future. Unlike the Rust marker above,
/// this may be inherited through `fulfill_with`, so any visible value makes chaining unsafe.
const FLUX_CHAINED_AUX_KEY: &CStr = c"flux::chained";
/// Aux storage key for the exclusive async bridge registration on a future.
const ASYNC_BRIDGE_AUX_KEY: &CStr = c"flux.rust.future_async_bridge";

/// Tracks the exclusive active AsyncFluxFuture registration for one C future.
///
/// Completed/dropped wrappers release their id, while a monotonically increasing id ensures
/// that a stale wrapper's later Drop cannot release a newer wrapper's registration.
struct FutureLocalAux<T> {
    owner: *mut flux_future_t,
    value: T,
}

impl<T: Default> FutureLocalAux<T> {
    fn new(owner: *mut flux_future_t) -> Self {
        Self {
            owner,
            value: T::default(),
        }
    }
}

#[derive(Default)]
struct AsyncBridgeRegistration {
    next_id: u64,
    active_id: Option<u64>,
    /// `then` is a single-slot C API. Once a public synchronous callback has claimed it,
    /// AsyncFluxFuture cannot safely determine whether that callback is still installed.
    sync_then_registered: bool,
    /// Reject registration while Flux is still setting up a continuation.
    native_registration_in_progress: bool,
}

/// A thread-local reference to a Flux future.
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<flux_core::future::OwnedFluxFuture>();
/// ```
pub struct FluxFuture<State: PossiblyDroppablePtr<flux_future_t> = Owned<flux_future_t>> {
    /// The underlying flux_future_t C pointer wrapped in the FluxPtr struct
    pub(crate) c_future: FluxPtr<flux_future_t, State>,
}

pub type OwnedFluxFuture = FluxFuture<Owned<flux_future_t>>;
pub type BorrowedFluxFuture<'a> = FluxFuture<Borrowed<'a, flux_future_t>>;

/// Look up (or create) private state associated with exactly one C future.
fn future_local_aux<T: Default>(
    future_ptr: *mut flux_future_t,
    key: &CStr,
) -> Result<*mut FutureLocalAux<T>> {
    // Flux futures may expose aux data from an embedded/parent future. Only reuse an entry
    // whose recorded owner is this exact future; otherwise install a local entry on this one.
    let existing =
        unsafe { flux_future_aux_get(future_ptr, key.as_ptr()) } as *mut FutureLocalAux<T>;
    if !existing.is_null() && unsafe { (*existing).owner == future_ptr } {
        return Ok(existing);
    }

    let created = Box::into_raw(Box::new(FutureLocalAux::<T>::new(future_ptr)));
    let rc = unsafe {
        flux_future_aux_set(
            future_ptr,
            key.as_ptr(),
            created as *mut c_void,
            Some(drop_boxed::<FutureLocalAux<T>>),
        )
    };
    if rc == -1 {
        let err = std::io::Error::last_os_error();
        drop(unsafe { Box::from_raw(created) });
        return Err(FluxError::System("flux_future_aux_set", err));
    }
    Ok(created)
}

fn reserve_future_continuation_slot(
    future_ptr: *mut flux_future_t,
    allow_existing_sync_then: bool,
) -> Result<()> {
    let bridge = future_local_aux::<AsyncBridgeRegistration>(future_ptr, ASYNC_BRIDGE_AUX_KEY)?;
    // SAFETY: callers operate on a future on its owning thread and this local entry is tied to
    // that future's lifetime.
    let bridge = unsafe { &mut (*bridge).value };
    if bridge.active_id.is_some() {
        return Err(FluxError::Logic(
            "Cannot claim a continuation slot while an AsyncFluxFuture is active".to_string(),
        ));
    }
    if bridge.native_registration_in_progress {
        return Err(FluxError::Logic(
            "Cannot claim a continuation slot during native registration".to_string(),
        ));
    }
    if bridge.sync_then_registered && !allow_existing_sync_then {
        return Err(FluxError::Logic(
            "Cannot claim a continuation slot after registering a synchronous then callback"
                .to_string(),
        ));
    }

    let claimed = future_local_aux::<bool>(future_ptr, CHAIN_AUX_KEY)?;
    // SAFETY: private marker associated with this exact future, with no escaping reference.
    let claimed = unsafe { &mut (*claimed).value };
    if *claimed {
        if allow_existing_sync_then && bridge.sync_then_registered {
            return Ok(());
        }
        return Err(FluxError::Logic(
            "This Flux future's continuation slot has already been claimed".to_string(),
        ));
    }
    *claimed = true;
    Ok(())
}

type ContinuationCell = RefCell<FutureContinuation>;

/// Owns the strong reference whose `into_raw` pointer Flux receives.
struct RegisteredContinuation(*const ContinuationCell);

impl RegisteredContinuation {
    fn new(callback: FutureContinuation) -> Self {
        Self(Rc::into_raw(Rc::new(RefCell::new(callback))))
    }

    fn as_arg(&self) -> *mut c_void {
        self.0.cast_mut().cast()
    }
}

impl Drop for RegisteredContinuation {
    fn drop(&mut self) {
        // SAFETY: this is the unique raw strong reference created by `new`.
        // A user capture can panic in Drop, including when a failed
        // registration is being cleaned up; never let it mask a Flux error.
        if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
            drop(Rc::from_raw(self.0))
        })) {
            std::mem::forget(panic);
        }
    }
}

#[derive(Default)]
struct ContinuationSlots {
    then: Option<Rc<RegisteredContinuation>>,
    and_then: Option<Rc<RegisteredContinuation>>,
    or_then: Option<Rc<RegisteredContinuation>>,
}

#[derive(Clone, Copy)]
enum ContinuationSlot {
    Then,
    AndThen,
    OrThen,
}

impl ContinuationSlots {
    fn get_mut(&mut self, slot: ContinuationSlot) -> &mut Option<Rc<RegisteredContinuation>> {
        match slot {
            ContinuationSlot::Then => &mut self.then,
            ContinuationSlot::AndThen => &mut self.and_then,
            ContinuationSlot::OrThen => &mut self.or_then,
        }
    }
}

impl Drop for ContinuationSlots {
    fn drop(&mut self) {
        // Drop each slot separately so one panicking capture cannot prevent
        // cleanup of the other slots or unwind through Flux's aux destructor.
        for callback in [self.then.take(), self.and_then.take(), self.or_then.take()] {
            if let Err(panic) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(callback)))
            {
                std::mem::forget(panic);
            }
        }
    }
}

/// Publish a stable callback argument before entering C, retaining the previous
/// cell across registration. Flux may invoke an initializer before returning.
fn publish_continuation(
    future_ptr: *mut flux_future_t,
    slot: ContinuationSlot,
    continuation: FutureContinuation,
) -> Result<(
    Rc<RegisteredContinuation>,
    Option<Rc<RegisteredContinuation>>,
)> {
    let store = future_local_aux::<RefCell<ContinuationSlots>>(future_ptr, CONTINUATIONS_AUX_KEY)?;
    let current = Rc::new(RegisteredContinuation::new(continuation));
    // SAFETY: the future is live and all access is confined to its owner thread.
    let previous = unsafe { &(*store).value }
        .borrow_mut()
        .get_mut(slot)
        .replace(current.clone());
    Ok((current, previous))
}

/// Roll back a failed registration without overwriting a newer reentrant one.
fn rollback_continuation(
    future_ptr: *mut flux_future_t,
    slot: ContinuationSlot,
    current: &Rc<RegisteredContinuation>,
    previous: Option<Rc<RegisteredContinuation>>,
) {
    let store = unsafe { flux_future_aux_get(future_ptr, CONTINUATIONS_AUX_KEY.as_ptr()) }
        as *mut FutureLocalAux<RefCell<ContinuationSlots>>;
    if store.is_null() || unsafe { (*store).owner != future_ptr } {
        return;
    }
    // Drop any replaced callback after releasing the RefCell borrow: its destructor may reenter.
    let removed = {
        let mut slots = unsafe { &(*store).value }.borrow_mut();
        let target = slots.get_mut(slot);
        if target
            .as_ref()
            .is_some_and(|value| Rc::ptr_eq(value, current))
        {
            std::mem::replace(target, previous)
        } else {
            None
        }
    };
    drop(removed);
}

/// Report a panic that was caught inside a callback invoked from C.
///
/// Neither trampoline can return a `Result` (a panic must not unwind into C, and Flux
/// callbacks return nothing), so the panic is reported here instead. If the future is
/// associated with a Flux handle, the message is logged through that handle. A future without
/// a handle has nowhere to log to, so the message goes to stderr instead of being lost.
fn report_callback_panic(
    future: &BorrowedFluxFuture<'_>,
    callback_kind: &str,
    panic: Box<dyn Any + Send>,
) {
    let panic_msg = if let Some(s) = panic.downcast_ref::<&str>() {
        *s
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.as_str()
    } else {
        "UNKNOWN PANIC"
    };
    // SAFETY: safe Rust use keeps the future, its associated handle, and reactor local to
    // this thread. Foreign aliases created through unsafe APIs must not concurrently use
    // those objects. In Flux 0.89 the future retains its associated handle, or its temporary
    // wait-context clone, for the duration of the callback. Initializers can run synchronously
    // during `then` or `wait_for`, not only during a reactor dispatch.
    match unsafe { future.get_flux() } {
        Ok(handle) => flux_log_error!(
            handle,
            "Panic caught in a FluxFuture {} callback: {}",
            callback_kind,
            panic_msg
        ),
        Err(_) => eprintln!(
            "Panic caught in a FluxFuture {} callback: {}",
            callback_kind, panic_msg
        ),
    }
}

/// The C callback for every continuation closure.
///
/// This function only borrows the closure, so it is safe for Flux to invoke it any number of
/// times. Panics are caught because they must not unwind into C.
extern "C" fn continuation_trampoline(f: *mut flux_future_t, arg: *mut c_void) {
    if arg.is_null() {
        return;
    }
    let mut future = match unsafe { FluxFuture::borrow_ptr(f) } {
        Ok(future) => future,
        Err(_) => return,
    };
    // A callback can synchronously release the last external reference (including via a
    // waker). Keep the C future and its aux-owned closure alive until the invocation ends.
    let keep_alive = match future.to_owned() {
        Ok(future) => future,
        Err(_) => return,
    };
    // SAFETY: the current slot (or an in-progress registration) owns this Rc
    // when Flux invokes it, and all operations are on the future's owner thread.
    let continuation = unsafe {
        Rc::increment_strong_count(arg as *const ContinuationCell);
        Rc::from_raw(arg as *const ContinuationCell)
    };
    // Nested reactor runs can re-enter this continuation. Never create overlapping mutable
    // references to the FnMut; skip a re-entrant invocation instead.
    if let Ok(mut continuation) = continuation.try_borrow_mut()
        && let Err(panic) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| continuation(&mut future)))
    {
        report_callback_panic(&future, "continuation", panic);
    }
    // A user callback's captured values may panic on drop. Contain this even
    // when replacement made the invocation the final owner of the old cell.
    if let Err(panic) =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(continuation)))
    {
        std::mem::forget(panic);
    }
    drop(keep_alive);
}

impl OwnedFluxFuture {
    pub fn new<F>(initializer: F) -> Result<Self>
    where
        F: Fn(&mut BorrowedFluxFuture<'_>) + 'static,
    {
        extern "C" fn trampoline<F>(f: *mut flux_future_t, arg: *mut c_void)
        where
            F: Fn(&mut BorrowedFluxFuture<'_>) + 'static,
        {
            // The closure is owned by the future's aux storage, which outlives this call
            let cb = unsafe { &*(arg as *const F) };
            let mut future = match unsafe { FluxFuture::borrow_ptr(f) } {
                Ok(f) => f,
                Err(_) => return,
            };
            if let Err(panic) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(&mut future)))
            {
                report_callback_panic(&future, "initializer", panic);
            }
        }

        let raw_cb = Box::into_raw(Box::new(initializer)) as *mut c_void;
        let ptr = match flux_try!(flux_future_create(Some(trampoline::<F>), raw_cb)) {
            Ok(ptr) => ptr,
            Err(e) => {
                drop(unsafe { Box::from_raw(raw_cb as *mut F) });
                return Err(e);
            }
        };
        // Flux may call the initializer lazily (e.g., from `then` or `wait_for`), possibly
        // after every Rust wrapper is gone, so tie the closure to the C future itself.
        let rc = unsafe {
            flux_future_aux_set(ptr, INIT_AUX_KEY.as_ptr(), raw_cb, Some(drop_boxed::<F>))
        };
        if rc == -1 {
            let err = std::io::Error::last_os_error();
            unsafe { flux_future_destroy(ptr) };
            drop(unsafe { Box::from_raw(raw_cb as *mut F) });
            return Err(FluxError::System("flux_future_aux_set", err));
        }
        Ok(FluxFuture {
            c_future: FluxPtr::create_owned(ptr, flux_future_destroy)?,
        })
    }

    /// Chain continuations onto this future, consuming it.
    ///
    /// `on_success` runs when this future is fulfilled successfully and `on_error` runs when
    /// it is fulfilled with an error. Either may be omitted, in which case the outcome it
    /// would have handled is passed along to the returned future. Each callback receives this
    /// ("previous") future and should call `continue_with_future`, `continue_with_error`, or
    /// `fulfill_next` to settle the returned ("next") future, or the previous future's own
    /// result is passed along once the callback returns.
    ///
    /// The chain takes over the caller's reference to this future, which is why it is
    /// consumed: the C library releases that reference itself. Call `to_owned` first to keep
    /// another handle to it.
    ///
    /// # Safety
    /// Flux v0.89 stores raw pointers between a chained predecessor and its successor, and its
    /// teardown/continuation paths do not make those relationships safe for independently-lived
    /// aliases. The caller must ensure that the returned successor remains alive until no alias
    /// of the predecessor can cause its chain callback to run. Also, every independently-owned
    /// alias of the predecessor must be dropped before the successor is destroyed; otherwise
    /// Flux may release the predecessor reference more than once. Conservatively, treat the
    /// predecessor reference consumed by this call as unusable after calling it, even if it
    /// returns `Err`: C ownership may already have transferred before a later setup step (such as
    /// reactor anchoring) fails. Any other predecessor aliases must likewise not be used after
    /// that point and must be dropped before the successor is destroyed. These requirements
    /// apply even if a callback is never run (for example, if the chain is dropped early).
    pub unsafe fn chain(
        mut self,
        on_success: Option<FutureContinuation>,
        on_error: Option<FutureContinuation>,
    ) -> Result<OwnedFluxFuture> {
        if on_success.is_none() && on_error.is_none() {
            return Err(FluxError::Logic(
                "At least one of the and_then/or_then callbacks must be provided".to_string(),
            ));
        }
        let future_ptr = self.c_future.as_mut_ptr();
        // Flux can expose inherited aux entries from a fulfilled-with source. Its composite
        // chaining implementation reuses the inherited successor without taking a reference,
        // so the Rust-local marker alone cannot prevent aliasing an existing C chain.
        if !unsafe { flux_future_aux_get(future_ptr, FLUX_CHAINED_AUX_KEY.as_ptr()) }.is_null() {
            return Err(FluxError::Logic(
                "Cannot chain a Flux future whose Flux continuation slot is already occupied"
                    .to_string(),
            ));
        }
        let bridge = self.async_bridge_registration()?;
        // The async bridge and composite chaining both rely on Flux callback slots whose
        // replacement semantics are not composable.
        if unsafe { (*bridge).value.active_id.is_some() } {
            return Err(FluxError::Logic(
                "Cannot chain a Flux future while an AsyncFluxFuture is active".to_string(),
            ));
        }
        // Flux v0.89's composite_future returns the same next future for repeated chaining.
        // Claim the continuation slot before registering anything: even a partially failed
        // registration may have left callbacks installed, so the claim is never rolled back.
        reserve_future_continuation_slot(future_ptr, false)?;

        // Publish both callbacks before handing the C future to Flux. Each has
        // its own slot; an active invocation retains its own reference.
        let success_arg = on_success
            .map(|cb| publish_continuation(future_ptr, ContinuationSlot::AndThen, cb))
            .transpose()?;
        let error_arg = on_error
            .map(|cb| publish_continuation(future_ptr, ContinuationSlot::OrThen, cb))
            .transpose()?;

        // Flux adopts this reference on success. On failure it is still ours to release.
        let raw = self.c_future.into_raw();
        let release_on_failure = |raw: *mut flux_future_t| {
            drop(unsafe { FluxFuture::from_ptr(raw) });
        };

        let mut next: *mut flux_future_t = std::ptr::null_mut();
        if let Some((callback, _previous)) = success_arg {
            let arg = callback.as_arg();
            next = unsafe { flux_future_and_then(raw, Some(continuation_trampoline), arg) };
            if next.is_null() {
                let err = std::io::Error::last_os_error();
                release_on_failure(raw);
                return Err(FluxError::System("flux_future_and_then", err));
            }
        }
        if let Some((callback, _previous)) = error_arg {
            let arg = callback.as_arg();
            // If `and_then` was also used, Flux returns the same "next" future again
            let error_next =
                unsafe { flux_future_or_then(raw, Some(continuation_trampoline), arg) };
            if error_next.is_null() {
                let err = std::io::Error::last_os_error();
                if next.is_null() {
                    release_on_failure(raw);
                } else {
                    // The chain already owns `raw`; destroying `next` tears it down
                    unsafe { flux_future_destroy(next) };
                }
                return Err(FluxError::System("flux_future_or_then", err));
            }
            next = error_next;
        }
        let next_future = unsafe { FluxFuture::from_ptr(next)? };
        // `next` copies the previous future's raw reactor pointer, so make sure it stays valid
        let reactor_ptr = unsafe { flux_future_get_reactor(next) };
        if !reactor_ptr.is_null() {
            unsafe { anchor_reactor(next, REACTOR_AUX_KEY, flux_future_aux_set, reactor_ptr)? };
        }
        Ok(next_future)
    }

    /// Run `callback` when this future is fulfilled successfully, consuming it.
    ///
    /// See [`OwnedFluxFuture::chain`] for the ownership rules.
    ///
    /// # Safety
    /// See [`OwnedFluxFuture::chain`] for the predecessor/successor lifetime requirements.
    pub unsafe fn and_then<F>(self, callback: F) -> Result<OwnedFluxFuture>
    where
        F: FnMut(&mut BorrowedFluxFuture<'_>) + 'static,
    {
        // SAFETY: the caller of this method accepts the chain lifetime contract.
        unsafe { self.chain(Some(Box::new(callback)), None) }
    }

    /// Run `callback` when this future is fulfilled with an error, consuming it.
    ///
    /// See [`OwnedFluxFuture::chain`] for the ownership rules.
    ///
    /// # Safety
    /// See [`OwnedFluxFuture::chain`] for the predecessor/successor lifetime requirements.
    pub unsafe fn or_then<F>(self, callback: F) -> Result<OwnedFluxFuture>
    where
        F: FnMut(&mut BorrowedFluxFuture<'_>) + 'static,
    {
        // SAFETY: the caller of this method accepts the chain lifetime contract.
        unsafe { self.chain(None, Some(Box::new(callback))) }
    }
}

impl<State: PossiblyDroppablePtr<flux_future_t>> FluxFuture<State> {
    /// Store user data under `name`. Keys beginning with `flux.rust.` or `flux::`
    /// are reserved for internal state and cannot be accessed through these methods.
    pub fn set_aux<T: Send + Sync + 'static>(&mut self, name: &str, data: T) -> Result<()> {
        if name.starts_with("flux.rust.") || name.starts_with("flux::") {
            return Err(FluxError::Logic("Reserved future aux key".to_string()));
        }
        let c_name = CString::new(name)?;
        let wrapper = Box::new(AuxThinPtrWrapper {
            inner: Box::new(data),
        });
        let raw_data_ptr = Box::into_raw(wrapper) as *mut c_void;

        extern "C" fn destroy_aux_trampoline(ptr: *mut c_void) {
            if !ptr.is_null() {
                let boxed = unsafe { Box::from_raw(ptr as *mut AuxThinPtrWrapper) };
                if let Err(panic) =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(boxed)))
                {
                    // A panic payload can itself have a panicking destructor.
                    std::mem::forget(panic);
                }
            }
        }

        let rc = unsafe {
            flux_future_aux_set(
                self.c_future.as_mut_ptr(),
                c_name.as_ptr(),
                raw_data_ptr,
                Some(destroy_aux_trampoline),
            )
        };
        if rc == -1 {
            // Capture errno before dropping user data, whose Drop impl may clobber errno
            let err = std::io::Error::last_os_error();
            let _ = unsafe { Box::from_raw(raw_data_ptr as *mut AuxThinPtrWrapper) };
            return Err(FluxError::System("flux_future_aux_set", err));
        }
        Ok(())
    }

    pub fn get_aux<T: 'static>(&self, name: &str) -> Result<&T> {
        let raw_ptr = self.get_aux_raw(name)?;
        let wrapper = unsafe { &*(raw_ptr as *const AuxThinPtrWrapper) };
        match wrapper.inner.downcast_ref::<T>() {
            Some(typed_ref) => Ok(typed_ref),
            None => Err(FluxError::Logic(format!(
                "Type mismatch for aux key '{name}'",
            ))),
        }
    }

    pub fn get_aux_raw(&self, name: &str) -> Result<*mut c_void> {
        if name.starts_with("flux.rust.") || name.starts_with("flux::") {
            return Err(FluxError::Logic("Reserved future aux key".to_string()));
        }
        let c_name = CString::new(name)?;
        flux_try!(flux_future_aux_get(
            self.c_future.as_mut_ptr(),
            c_name.as_ptr()
        ))
    }

    /// Associate a reactor with this future.
    ///
    /// The future keeps its own reference to the reactor, tied to the lifetime of the C
    /// future, so the reactor stays valid for as long as the future (or any clone of it) exists.
    pub fn set_reactor<ReactState: PossiblyDroppablePtr<flux_reactor_t>>(
        &mut self,
        reactor: &Reactor<ReactState>,
    ) -> Result<()> {
        let reactor_ptr = reactor.c_reactor.as_mut_ptr();
        unsafe {
            flux_future_set_reactor(self.c_future.as_mut_ptr(), reactor_ptr);
        }
        // Replaces (and releases) any reference taken by a previous call
        unsafe {
            anchor_reactor(
                self.c_future.as_mut_ptr(),
                REACTOR_AUX_KEY,
                flux_future_aux_set,
                reactor_ptr,
            )
        }
    }

    /// Get the Reactor associated with this future.
    ///
    /// # Safety
    /// The returned `Reactor` may share underlying C state
    /// with the handle and reactor that created this future.
    ///
    /// In multi-threaded environments (e.g., Tokio/Smol async runtimes), invoking
    /// methods on this reactor while an async driver is actively ticking the reactor
    /// on another thread causes an un-synchronized C data race and undefined behavior.
    ///
    /// You must ensure that no other thread is concurrently ticking the reactor
    /// or mutating the handle while using the returned `Reactor`.
    ///
    /// In single-threaded environments, this method is completely safe.
    pub unsafe fn get_reactor(&self) -> Result<BorrowedReactor<'_>> {
        let ptr = flux_try!(flux_future_get_reactor(self.c_future.as_mut_ptr()))?;
        unsafe { Reactor::borrow_ptr(ptr) }
    }

    pub fn set_flux(&mut self, handle: &FluxHandle) {
        unsafe {
            flux_future_set_flux(self.c_future.as_mut_ptr(), handle.h.as_mut_ptr());
        }
    }

    /// Get the FluxHandle associated with this future.
    ///
    /// # Safety
    /// The returned `FluxHandle` may share underlying C state
    /// with the handle and reactor that created this future.
    ///
    /// In multi-threaded environments (e.g., Tokio/Smol async runtimes), invoking
    /// methods on this handle while an async driver is actively ticking the reactor
    /// on another thread causes an un-synchronized C data race and undefined behavior.
    ///
    /// You must ensure that no other thread is concurrently ticking the reactor
    /// or accessing the handle in a conflicting way while using the returned `FluxHandle`.
    /// The associated native handle must remain valid for the entire use of the borrow.
    /// External C aliases and unsafe Rust pointer conversions must obey these requirements
    /// even if the Rust wrappers themselves are thread-local.
    pub unsafe fn get_flux(&self) -> Result<BorrowedFluxHandle<'_>> {
        let ptr = flux_try!(flux_future_get_flux(self.c_future.as_mut_ptr()))?;
        unsafe { FluxHandle::borrow_ptr(ptr) }
    }

    /// Created an Rust-owned version of this FluxFuture.
    ///
    /// Under the hood, this method does the same thing as FluxFuture's implementation
    /// of the Clone trait. However, Clone also copies the lifetime bound of the FluxFuture
    /// object. So, with Clone, a user can go from `FluxFuture<'a>` to `FluxFuture<'a>` or from
    /// `FluxFuture<'static>` to `FluxFuture<'static>`, but they cannot go from `FluxFuture<'a>`
    /// to `FluxFuture<'static>`. This method provides a way to do that lifetime upgrade.
    pub fn to_owned(&self) -> Result<OwnedFluxFuture> {
        unsafe {
            flux_future_incref(self.c_future.as_mut_ptr());
        }
        Ok(FluxFuture {
            c_future: FluxPtr::create_owned(self.c_future.as_mut_ptr(), flux_future_destroy)?,
        })
    }

    /// Reset the Flux future.
    ///
    /// This method is a thin wrapper around `flux_future_reset`.
    pub fn reset(&mut self) -> Result<()> {
        unsafe { flux_future_reset(self.c_future.as_mut_ptr()) };
        Ok(())
    }

    /// Check if an error was reported on the future.
    ///
    /// This method is a thin wrapper around `flux_future_has_error` and `flux_future_error_string`.
    pub fn check_error(&self) -> Result<()> {
        let has_error = unsafe { flux_future_has_error(self.c_future.as_mut_ptr()) };
        if has_error {
            let errstr = unsafe { flux_future_error_string(self.c_future.as_mut_ptr()) };
            if errstr.is_null() {
                return Err(FluxError::Logic(String::from(
                    "Error occured, but no error string is provided.",
                )));
            }
            let c_str = unsafe { CStr::from_ptr(errstr) };
            return Err(FluxError::Logic(c_str.to_str()?.to_owned()));
        }
        Ok(())
    }

    /// Register `callback` to run when this future is fulfilled.
    ///
    /// This is a wrapper around `flux_future_then`. The future needs a reactor (see
    /// `set_reactor`). Flux keeps the callback registered across `reset`, so for a future that
    /// is fulfilled repeatedly (e.g., a streaming RPC) it runs once per fulfillment. The
    /// callback is owned by the C future until it is replaced or the future is destroyed;
    /// an invocation in progress retains it until it returns.
    ///
    /// A negative `timeout` means no timeout. Calling `then` again replaces the callback,
    /// unless an `AsyncFluxFuture` currently owns the continuation slot.
    pub fn then<F>(&mut self, timeout: f64, callback: F) -> Result<()>
    where
        F: FnMut(&mut BorrowedFluxFuture<'_>) + 'static,
    {
        let bridge = self.async_bridge_registration()?;
        if unsafe { (*bridge).value.active_id.is_some() } {
            return Err(FluxError::Logic(
                "Cannot replace the continuation while an AsyncFluxFuture is active".to_string(),
            ));
        }
        // Reserve before calling Flux, which can synchronously run the initializer.
        // Keep the markers on failure: Flux versions may differ in partial setup.
        reserve_future_continuation_slot(self.c_future.as_mut_ptr(), true)?;
        unsafe { (*bridge).value.sync_then_registered = true };
        self.register_then(timeout, Box::new(callback))
    }

    /// Register the continuation for the exclusive async bridge. Kept separate from the
    /// public `then` API so a bridge can register after claiming its slot.
    pub(crate) fn then_for_async_bridge<F>(&mut self, timeout: f64, callback: F) -> Result<()>
    where
        F: FnMut(&mut BorrowedFluxFuture<'_>) + 'static,
    {
        self.register_then(timeout, Box::new(callback))
    }

    fn register_then(&mut self, timeout: f64, callback: FutureContinuation) -> Result<()> {
        let future_ptr = self.c_future.as_mut_ptr();
        let bridge = self.async_bridge_registration()?;
        if unsafe { (*bridge).value.native_registration_in_progress } {
            return Err(FluxError::Logic(
                "Cannot re-register a continuation during native registration".to_string(),
            ));
        }
        let (current, previous) =
            publish_continuation(future_ptr, ContinuationSlot::Then, callback)?;
        let arg = current.as_arg();
        unsafe { (*bridge).value.native_registration_in_progress = true };
        let rc =
            unsafe { flux_future_then(future_ptr, timeout, Some(continuation_trampoline), arg) };
        // Capture errno before releasing any Rust callback, then allow
        // destructor-driven reactor dispatch or registration after C returns.
        let error = (rc == -1).then(std::io::Error::last_os_error);
        unsafe { (*bridge).value.native_registration_in_progress = false };
        if rc == -1 {
            // The inspected Flux releases v0.71.0 through v0.91.0 return errors
            // before installing the callback; watcher or timeout state may still
            // have changed. Errno was captured before any callback cleanup.
            rollback_continuation(future_ptr, ContinuationSlot::Then, &current, previous);
            return Err(FluxError::System(
                "flux_future_then",
                error.expect("failed registration"),
            ));
        }
        // Release the old slot after Flux has installed the new pointer.
        // A nested registration may already have superseded `current`.
        drop(previous);
        Ok(())
    }

    fn async_bridge_registration(
        &mut self,
    ) -> Result<*mut FutureLocalAux<AsyncBridgeRegistration>> {
        future_local_aux(self.c_future.as_mut_ptr(), ASYNC_BRIDGE_AUX_KEY)
    }

    /// Claim the future's single continuation slot for an AsyncFluxFuture.
    pub(crate) fn begin_async_bridge(&mut self) -> Result<u64> {
        let registration = self.async_bridge_registration()?;
        let registration = unsafe { &mut (*registration).value };
        if registration.active_id.is_some() {
            return Err(FluxError::Logic(
                "This Flux future already has an active AsyncFluxFuture wrapper".to_string(),
            ));
        }
        if registration.native_registration_in_progress {
            return Err(FluxError::Logic(
                "Cannot create an AsyncFluxFuture during native registration".to_string(),
            ));
        }
        let chain_marker = future_local_aux::<bool>(self.c_future.as_mut_ptr(), CHAIN_AUX_KEY)?;
        if unsafe { (*chain_marker).value } {
            return Err(FluxError::Logic(
                "Cannot wrap a future with an occupied continuation slot in AsyncFluxFuture"
                    .to_string(),
            ));
        }
        if registration.sync_then_registered {
            return Err(FluxError::Logic(
                "Cannot wrap a Flux future with AsyncFluxFuture after registering a synchronous then callback".to_string(),
            ));
        }
        let id = registration.next_id.max(1);
        registration.next_id = id.checked_add(1).ok_or_else(|| {
            FluxError::Logic("AsyncFluxFuture registration id space exhausted".to_string())
        })?;
        registration.active_id = Some(id);
        Ok(id)
    }

    /// Release an async bridge claim, if it is still the current claim.
    pub(crate) fn end_async_bridge(&mut self, id: u64) {
        let ptr = self.c_future.as_mut_ptr();
        // A claim is only created by begin_async_bridge, which also installs this aux value.
        let registration = unsafe { flux_future_aux_get(ptr, ASYNC_BRIDGE_AUX_KEY.as_ptr()) }
            as *mut FutureLocalAux<AsyncBridgeRegistration>;
        if !registration.is_null() && unsafe { (*registration).owner == ptr } {
            let registration = unsafe { &mut (*registration).value };
            if registration.active_id == Some(id) {
                registration.active_id = None;
            }
        }
    }

    /// Continue the "next" future of a chain with `result_future`.
    ///
    /// This is only valid inside an `and_then`/`or_then` callback, with `self` being the
    /// future the callback received. It wraps `flux_future_continue`.
    ///
    /// # Safety
    /// Flux v0.89 registers a continuation on `result_future` using a raw successor pointer;
    /// it does not retain the **chain successor**. The caller must retain the successor returned
    /// by `chain`, `and_then`, or `or_then` until Flux has finished invoking the continuation
    /// installed on `result_future`. The continuation slot on `result_future` must also be unused
    /// and must not be replaced while this continuation is pending: Flux v0.89 overwrites that
    /// slot without checking for an existing Rust or C continuation. The caller must ensure the
    /// intermediate future is invoked exactly once: it must not be reset or re-fulfilled while
    /// this raw-successor continuation may still run. Holding a reference only to `result_future`
    /// is not sufficient. Violating these requirements can cause use-after-free or leak the
    /// intermediate future.
    ///
    /// Flux takes over the caller's reference to `result_future`, which is why it is passed
    /// by value. The exception is when `result_future` is this same future: then Flux does not
    /// adopt the caller's reference, so it is released here.
    pub unsafe fn continue_with_future(&mut self, result_future: OwnedFluxFuture) -> Result<()> {
        let same_future = result_future.c_future.as_mut_ptr() == self.c_future.as_mut_ptr();
        flux_try!(empty_ok
            flux_future_continue(
                self.c_future.as_mut_ptr(),
                result_future.c_future.as_mut_ptr(),
            )
        )?;
        if same_future {
            // With `result_future == self`, `flux_future_continue` fulfills the next future
            // immediately via `flux_future_fulfill_with`, which takes its own new reference to
            // the future instead of adopting ours. Dropping `result_future` therefore just
            // decrements the reference count on our C pointer; the future stays alive for as
            // long as Flux (or anyone else) still holds a reference to it.
            drop(result_future);
        } else {
            // Flux now owns this reference and releases it itself.
            let _ = result_future.c_future.into_raw();
        }
        Ok(())
    }

    /// Continue the "next" future of a chain without ever fulfilling it from the previous
    /// future's result. Another call (e.g., `fulfill_next`) must fulfill it.
    pub fn continue_without_result(&mut self) -> Result<()> {
        flux_try!(empty_ok flux_future_continue(self.c_future.as_mut_ptr(), std::ptr::null_mut()))
    }

    pub fn continue_with_error(&mut self, errnum: i32, errstr: Option<&str>) -> Result<()> {
        let c_str = match errstr {
            Some(s) => Some(CString::new(s)?),
            None => None,
        };
        let errstr_ptr = match &c_str {
            Some(cs) => cs.as_ptr(),
            None => std::ptr::null(),
        };
        unsafe { flux_future_continue_error(self.c_future.as_mut_ptr(), errnum, errstr_ptr) };
        Ok(())
    }

    extern "C" fn free_boxed_data_for_fulfill<T>(arg: *mut c_void) {
        if !arg.is_null() {
            let boxed = unsafe { Box::from_raw(arg as *mut T) };
            if let Err(panic) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(boxed)))
            {
                // Dropping an arbitrary panic payload can itself panic across the C boundary.
                std::mem::forget(panic);
            }
        }
    }

    /// Fulfill the next future in the chain of futures.
    ///
    /// This method is a wrapper around `flux_future_fulfill_next`.
    ///
    /// # Returns:
    ///
    /// * `Ok(true)` if the next future was successfully fulfilled.
    /// * `Ok(false)` if there is not a next future to fulfill.
    ///
    /// Results must not borrow non-static data because Flux can retain them.
    /// ```compile_fail
    /// use flux_core::future::OwnedFluxFuture;
    /// fn submit(f: &mut OwnedFluxFuture, value: &u32) {
    ///     f.fulfill_next(Box::new(value)).unwrap();
    /// }
    /// ```
    pub fn fulfill_next<T: 'static>(&mut self, result: Box<T>) -> Result<bool> {
        let raw_ptr = Box::into_raw(result) as *mut c_void;
        let rc = unsafe {
            flux_future_fulfill_next(
                self.c_future.as_mut_ptr(),
                raw_ptr,
                Some(Self::free_boxed_data_for_fulfill::<T>),
            )
        };
        if rc == -1 {
            // Flux does not take ownership of the result when it fails, so reclaim it
            // (after capturing errno, since dropping the value can run arbitrary code)
            let last_os_error = std::io::Error::last_os_error();
            drop(unsafe { Box::from_raw(raw_ptr as *mut T) });
            let errno_val = last_os_error.raw_os_error();
            if let Some(inner_errno_val) = errno_val
                && inner_errno_val == libc::EINVAL
            {
                return Ok(false);
            }
            return Err(FluxError::System("flux_future_fulfill_next", last_os_error));
        }
        Ok(true)
    }

    /// Fulfill this future with a result retained by Flux until it is reset or destroyed.
    ///
    /// ```compile_fail
    /// use flux_core::future::OwnedFluxFuture;
    /// fn submit(f: &mut OwnedFluxFuture, value: &u32) {
    ///     f.fulfill(Some(Box::new(value))).unwrap();
    /// }
    /// ```
    pub fn fulfill<T: 'static>(&mut self, result: Option<Box<T>>) -> Result<()> {
        let raw_ptr = result
            .map(|r| Box::into_raw(r) as *mut c_void)
            .unwrap_or(std::ptr::null_mut());
        let free_fn: Option<unsafe extern "C" fn(*mut c_void)> = if raw_ptr.is_null() {
            None
        } else {
            Some(Self::free_boxed_data_for_fulfill::<T>)
        };
        unsafe { flux_future_fulfill(self.c_future.as_mut_ptr(), raw_ptr, free_fn) };
        Ok(())
    }

    pub fn fulfill_error(&mut self, errnum: i32, errstr: Option<&str>) -> Result<()> {
        let c_str = match errstr {
            Some(s) => Some(CString::new(s)?),
            None => None,
        };
        let errstr_ptr = match &c_str {
            Some(cs) => cs.as_ptr(),
            None => std::ptr::null(),
        };
        unsafe { flux_future_fulfill_error(self.c_future.as_mut_ptr(), errnum, errstr_ptr) };
        Ok(())
    }

    pub fn fulfill_with(&mut self, other_future: &FluxFuture) -> Result<()> {
        flux_try!(empty_ok flux_future_fulfill_with(
            self.c_future.as_mut_ptr(),
            other_future.c_future.as_mut_ptr(),
        ))
    }

    pub fn fatal_error(&mut self, errnum: i32, errstr: Option<&str>) -> Result<()> {
        let c_str = match errstr {
            Some(s) => Some(CString::new(s)?),
            None => None,
        };
        let errstr_ptr = match &c_str {
            Some(cs) => cs.as_ptr(),
            None => std::ptr::null(),
        };
        unsafe { flux_future_fatal_error(self.c_future.as_mut_ptr(), errnum, errstr_ptr) };
        Ok(())
    }

    /// Block until the future is fulfilled or until a specified timeout, whichever happens first.
    ///
    /// # Returns
    /// * `Ok(true)` if the future was successfully waited on.
    /// * `Ok(false)` if the wait timed out.
    /// * `Err(FluxError)` on error.
    pub fn wait_for(&self, timeout: f64) -> Result<bool> {
        let rc = unsafe { flux_future_wait_for(self.c_future.as_mut_ptr(), timeout) };
        if rc == -1 {
            let last_os_error = std::io::Error::last_os_error();
            let errno_val = last_os_error.raw_os_error();
            if let Some(inner_errno_val) = errno_val
                && inner_errno_val == libc::ETIMEDOUT
            {
                return Ok(false);
            }
            return Err(FluxError::System("flux_future_wait_for", last_os_error));
        }
        Ok(true)
    }

    pub fn first_child(&self) -> Result<Option<String>> {
        let c_str_ptr = unsafe { flux_future_first_child(self.c_future.as_mut_ptr()) };
        if c_str_ptr.is_null() {
            return Ok(None);
        }
        let c_str = unsafe { CStr::from_ptr(c_str_ptr) };
        Ok(Some(c_str.to_str()?.to_owned()))
    }

    pub fn next_child(&self) -> Result<Option<String>> {
        let c_str_ptr = unsafe { flux_future_next_child(self.c_future.as_mut_ptr()) };
        if c_str_ptr.is_null() {
            return Ok(None);
        }
        let c_str = unsafe { CStr::from_ptr(c_str_ptr) };
        Ok(Some(c_str.to_str()?.to_owned()))
    }

    pub fn get_child(&self, name: &str) -> Result<Option<BorrowedFluxFuture<'_>>> {
        let c_name = CString::new(name)?;
        let flux_future_ptr =
            unsafe { flux_future_get_child(self.c_future.as_mut_ptr(), c_name.as_ptr()) };
        if flux_future_ptr.is_null() {
            return Ok(None);
        }
        Ok(Some(unsafe { FluxFuture::borrow_ptr(flux_future_ptr)? }))
    }

    pub fn get(&self) -> Result<*const c_void> {
        let mut result_ptr: *const c_void = std::ptr::null();
        flux_try!(flux_future_get(self.c_future.as_mut_ptr(), &mut result_ptr))?;
        Ok(result_ptr)
    }
}

impl Clone for OwnedFluxFuture {
    fn clone(&self) -> Self {
        self.to_owned()
            .expect("Failed to increment the reference count on the Flux future")
    }
}

unsafe impl<'a> BorrowFluxPtr for BorrowedFluxFuture<'a> {
    type CType = flux_future_t;
    type FromRawArgs = ();

    unsafe fn borrow_raw(ptr: *mut Self::CType, _args: Self::FromRawArgs) -> Result<Self> {
        Ok(Self {
            c_future: FluxPtr::create_borrowed(ptr)?,
        })
    }
}

unsafe impl FromFluxPtr for OwnedFluxFuture {
    type CType = flux_future_t;
    type FromRawArgs = ();

    unsafe fn from_raw(ptr: *mut Self::CType, _args: Self::FromRawArgs) -> Result<Self> {
        Ok(Self {
            c_future: FluxPtr::create_owned(ptr, flux_future_destroy)?,
        })
    }
}

unsafe impl<State: PossiblyDroppablePtr<flux_future_t>> AsFluxPtr for FluxFuture<State> {
    define_as_flux_ptr_body!(flux_future_t, c_future);
}

unsafe impl IntoFluxPtr for OwnedFluxFuture {
    // Everything the C future depends on (the initializer, continuations, and reactor
    // reference) lives in its own aux storage, so the pointer can be handed over as-is.
    fn into_raw(self) -> *mut Self::CType {
        self.c_future.into_raw()
    }
}

fn push_to_collective_future<State: PossiblyDroppablePtr<flux_future_t>>(
    coll_future: &mut OwnedFluxFuture,
    name: &str,
    child_future: FluxFuture<State>,
) -> Result<()> {
    let c_name = CString::new(name)?;
    let child_ptr = child_future.c_future.as_mut_ptr();
    // A collective registers its own completion continuation on each child. Claim that slot
    // before handing the child to Flux so safe Rust wrappers cannot replace it with `then`, a
    // chain, or an async bridge. Keep the claim if `flux_future_push` later fails: Flux may
    // have partially registered the child callback.
    reserve_future_continuation_slot(child_ptr, false)?;
    // Increment the ref count of the future since it will be auto-decremented by drop at the
    // end of this function.
    unsafe { flux_future_incref(child_future.c_future.as_mut_ptr()) };
    flux_try!(empty_ok
        flux_future_push(
            coll_future.c_future.as_mut_ptr(),
            c_name.as_ptr(),
            child_ptr,
        )
    )
}

/// Create a wait-all collective from child futures.
///
/// # Safety
/// Flux v0.89 installs child callbacks containing a raw pointer to the collective parent. The
/// caller must keep the returned collective alive until each child callback has been detached
/// or that child has been destroyed. Merely observing one callback run is not enough if a child
/// can be reset and invoke its callback again. In particular, wait-any does not make it safe to
/// drop the collective while losing children remain alive. No child may be fulfilled or reset in
/// a way that invokes its callback after the collective is destroyed. This applies to aliases of
/// the child futures as well as the values moved here. If this function returns `Err` after any
/// child was pushed, the caller must ensure no callback into the partially-built, now-destroyed
/// parent can run. Do not poll, fulfill, reset, or otherwise use surviving child aliases unless
/// it is known that no callback was installed or remains pending. Flux may also retain a child
/// if `flux_future_push` fails after taking ownership; such a failure can leak that reference.
pub unsafe fn create_wait_all_future<State: PossiblyDroppablePtr<flux_future_t>>(
    futures: HashMap<String, FluxFuture<State>>,
) -> Result<OwnedFluxFuture> {
    let raw_coll_future = flux_try!(flux_future_wait_all_create())?;
    let mut coll_future = unsafe { FluxFuture::from_ptr(raw_coll_future)? };
    for (name, child_future) in futures.into_iter() {
        push_to_collective_future(&mut coll_future, &name, child_future)?;
    }
    Ok(coll_future)
}

/// Create a wait-any collective from child futures.
///
/// # Safety
/// Flux v0.89 installs child callbacks containing a raw pointer to the collective parent. The
/// caller must keep the returned collective alive until each child callback has been detached
/// or that child has been destroyed. Merely observing one callback run is not enough if a child
/// can be reset and invoke its callback again. In particular, wait-any does not make it safe to
/// drop the collective while losing children remain alive. No child may be fulfilled or reset in
/// a way that invokes its callback after the collective is destroyed. This applies to aliases of
/// the child futures as well as the values moved here. If this function returns `Err` after any
/// child was pushed, the caller must ensure no callback into the partially-built, now-destroyed
/// parent can run. Do not poll, fulfill, reset, or otherwise use surviving child aliases unless
/// it is known that no callback was installed or remains pending. Flux may also retain a child
/// if `flux_future_push` fails after taking ownership; such a failure can leak that reference.
pub unsafe fn create_wait_any_future<State: PossiblyDroppablePtr<flux_future_t>>(
    futures: HashMap<String, FluxFuture<State>>,
) -> Result<OwnedFluxFuture> {
    let raw_coll_future = flux_try!(flux_future_wait_any_create())?;
    let mut coll_future = unsafe { FluxFuture::from_ptr(raw_coll_future)? };
    for (name, child_future) in futures.into_iter() {
        push_to_collective_future(&mut coll_future, &name, child_future)?;
    }
    Ok(coll_future)
}
