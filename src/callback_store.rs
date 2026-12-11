//! Storage that ties Rust callback state to the lifetime of the C object that uses it.
//!
//! Flux invokes callbacks with a `void *arg` that it keeps for as long as the callback is
//! registered, possibly across many invocations and possibly after every Rust wrapper for
//! the C object is gone (e.g., a plugin that is only ever seen through a borrowed wrapper).
//! Keeping the closure inside a Rust wrapper therefore leaves C holding a dangling pointer as
//! soon as that wrapper is dropped.
//!
//! The helpers here instead park the state in the C object's own aux storage, whose
//! destructor runs exactly when the C object is destroyed:
//!
//! * [`aux_get_or_create`] finds (or creates) a Rust value stored under a private key.
//! * [`CallbackStore`] is a value that owns a list of boxed items whose addresses stay stable
//!   (so they can be handed to C as callback arguments) until the C object is destroyed.
//! * [`anchor_reactor`] ties a reference on a reactor to the C object that points at it.
//!
//! Callbacks that Flux may run re-entrantly, or that can unregister themselves while running,
//! additionally hold their own `Arc` reference for the duration of each invocation (see
//! `msg_handler_trampoline`), so the state they use cannot be freed underneath them.
//!
//! Items are never freed before the C object is destroyed, even when they are replaced or
//! unregistered. Flux can still be running a callback at that moment (e.g., a callback that
//! unregisters itself), so freeing early would be a use-after-free.

use std::cell::RefCell;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::sync::Arc;

use flux_sys::core::{flux_free_f, flux_reactor_destroy, flux_reactor_incref, flux_reactor_t};

use crate::error::{FluxError, Result};

/// The signature of a `flux_*_aux_get` function for the C type `O`.
pub(crate) type AuxGetFn<O> = unsafe extern "C" fn(*mut O, *const c_char) -> *mut c_void;

/// The signature of a `flux_*_aux_set` function for the C type `O`.
pub(crate) type AuxSetFn<O> =
    unsafe extern "C" fn(*mut O, *const c_char, *mut c_void, flux_free_f) -> c_int;

/// A reference-counted cell holding one callback closure that Flux invokes.
///
/// The raw pointer to the cell is what Flux receives as the callback argument. Whoever
/// registers the callback keeps an `Arc` to the cell for as long as the registration exists
/// (e.g., in a plugin's aux storage), and the trampoline takes its *own* reference for the
/// duration of every invocation with [`CallbackCell::acquire`]. That second reference is what
/// makes it safe for a callback to unregister itself, or to destroy the object it is
/// registered on, while it is running: the closure it is executing cannot be freed under it.
pub(crate) struct CallbackCell<F> {
    callback: RefCell<F>,
}

impl<F> CallbackCell<F> {
    pub(crate) fn new(callback: F) -> Arc<Self> {
        Arc::new(Self {
            callback: RefCell::new(callback),
        })
    }

    /// The raw pointer to hand to C as the callback argument. It does not own a reference,
    /// so the caller must keep the `Arc` alive for as long as C can invoke the callback.
    pub(crate) fn as_arg(self: &Arc<Self>) -> *mut c_void {
        Arc::as_ptr(self) as *mut c_void
    }

    /// Take a new strong reference from a callback argument created by [`Self::as_arg`].
    ///
    /// # Safety
    ///
    /// `arg` must be a pointer returned by `as_arg` for a cell that is still alive (i.e., the
    /// registration that owns it has not been torn down). Holding the returned `Arc` keeps it
    /// alive from then on.
    pub(crate) unsafe fn acquire(arg: *mut c_void) -> Arc<Self> {
        unsafe {
            Arc::increment_strong_count(arg as *const Self);
            Arc::from_raw(arg as *const Self)
        }
    }

    /// Borrow the closure for one invocation.
    ///
    /// Returns `None` if the closure is already running further up the stack (Flux invoked
    /// the same callback re-entrantly, e.g. because the callback ran the reactor). Handing out
    /// a second `&mut` to the closure would be undefined behavior, so the caller must skip the
    /// invocation.
    pub(crate) fn try_borrow_mut(&self) -> Option<std::cell::RefMut<'_, F>> {
        self.callback.try_borrow_mut().ok()
    }
}

/// Owns boxed values whose addresses are stable and which are freed together.
pub(crate) struct CallbackStore<T> {
    items: Vec<*mut T>,
}

impl<T> Default for CallbackStore<T> {
    fn default() -> Self {
        Self { items: Vec::new() }
    }
}

impl<T> CallbackStore<T> {
    /// Move `value` to the heap and return a pointer to it that stays valid until the store
    /// (and therefore the C object that owns the store) is destroyed.
    pub(crate) fn push(&mut self, value: T) -> *mut T {
        let ptr = Box::into_raw(Box::new(value));
        self.items.push(ptr);
        ptr
    }
}

impl<T> Drop for CallbackStore<T> {
    fn drop(&mut self) {
        for ptr in self.items.drain(..) {
            // Contain a panic in one item's destructor so the remaining items are still freed
            let boxed = unsafe { Box::from_raw(ptr) };
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(boxed)));
        }
    }
}

/// An aux-storage destructor that frees a `Box<S>`.
///
/// A panic in `S`'s destructor (e.g., a user closure whose captured state panics when
/// dropped) must not unwind into C, which would abort the process, so it is caught and
/// discarded.
pub(crate) extern "C" fn drop_boxed<S>(ptr: *mut c_void) {
    if !ptr.is_null() {
        let boxed = unsafe { Box::from_raw(ptr as *mut S) };
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(boxed)));
    }
}

/// Look up the `S` stored under `key` in `owner`'s aux storage, creating it first if needed.
///
/// The value is destroyed when `owner` is destroyed. The returned pointer stays valid until
/// then. Replacing the entry is never done by this function.
///
/// # Safety
///
/// * `owner` must be a valid pointer to a live C object that `get` and `set` operate on.
/// * `key` must only ever be used with this same type `S`. Use a private `flux.rust.*` key
///   per type so that nothing else can store a different type under it.
/// * The returned pointer must only be used from the thread that owns `owner`, and not be
///   turned into overlapping `&mut` references.
pub(crate) unsafe fn aux_get_or_create<O, S: Default>(
    owner: *mut O,
    key: &CStr,
    get: AuxGetFn<O>,
    set: AuxSetFn<O>,
) -> Result<*mut S> {
    let existing = unsafe { get(owner, key.as_ptr()) } as *mut S;
    if !existing.is_null() {
        return Ok(existing);
    }
    let created = Box::into_raw(Box::new(S::default()));
    let rc = unsafe {
        set(
            owner,
            key.as_ptr(),
            created as *mut c_void,
            Some(drop_boxed::<S>),
        )
    };
    if rc == -1 {
        let err = std::io::Error::last_os_error();
        drop(unsafe { Box::from_raw(created) });
        return Err(FluxError::System("flux_aux_set", err));
    }
    Ok(created)
}

extern "C" fn drop_reactor_reference(ptr: *mut c_void) {
    if !ptr.is_null() {
        unsafe { flux_reactor_destroy(ptr as *mut flux_reactor_t) };
    }
}

/// Take a reference on `reactor` and tie it to the lifetime of `owner`.
///
/// C objects (futures, handles) store only a raw pointer to their reactor, so without this
/// the reactor can be freed while the object still points at it. Anchoring again under the
/// same `key` replaces (and releases) the previous reference.
///
/// # Safety
///
/// `owner` and `reactor` must be valid pointers, and `get`/`set` must operate on `owner`.
pub(crate) unsafe fn anchor_reactor<O>(
    owner: *mut O,
    key: &CStr,
    set: AuxSetFn<O>,
    reactor: *mut flux_reactor_t,
) -> Result<()> {
    unsafe { flux_reactor_incref(reactor) };
    let rc = unsafe {
        set(
            owner,
            key.as_ptr(),
            reactor as *mut c_void,
            Some(drop_reactor_reference),
        )
    };
    if rc == -1 {
        let err = std::io::Error::last_os_error();
        unsafe { flux_reactor_destroy(reactor) };
        return Err(FluxError::System("flux_aux_set", err));
    }
    Ok(())
}
