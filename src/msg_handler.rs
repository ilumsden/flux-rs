use std::cell::{Cell, RefCell};
use std::ffi::{CString, c_void};
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use flux_sys::core::{
    flux_match, flux_msg_handler_allow_rolemask, flux_msg_handler_create,
    flux_msg_handler_deny_rolemask, flux_msg_handler_destroy, flux_msg_handler_start,
    flux_msg_handler_stop, flux_msg_handler_t, flux_msg_t, flux_t,
};

use crate::error::{Result, flux_try};
use crate::flux_log_error;
use crate::flux_ptr_management::{
    AsFluxPtr, BorrowFluxPtr, BorrowFluxPtrNoArgs, Borrowed, FluxPtr, FromFluxPtr, Owned,
    PossiblyDroppablePtr,
};
use crate::handle::{FluxHandle, OwnedFluxHandle};
use crate::msg::{BorrowedMessage, MessageMatch, MessageRolemask, MessageType};

/// The type of a Rust callback invoked for a message that matches a [`MsgHandler`].
///
/// The callback is `FnMut` and may be invoked many times (once per matching message). It
/// receives a borrowed [`BorrowedMsgHandler`] and [`BorrowedMessage`] valid for the
/// invocation. To retain the message, call [`crate::msg::Message::to_owned`] for a shared
/// reference or [`crate::msg::Message::try_clone`] for an independent copy.
///
/// It runs on the thread that runs the handle's reactor, so it does not need to be `Send`.
/// A borrowed message cannot escape the callback:
///
/// ```compile_fail
/// use flux_core::msg_handler::MsgHandlerCallback;
/// let mut saved = None;
/// let _: MsgHandlerCallback = Box::new(move |_, _, msg| { saved = Some(msg); });
/// ```
pub type MsgHandlerCallback =
    Box<dyn for<'a> FnMut(OwnedFluxHandle, BorrowedMsgHandler<'a>, BorrowedMessage<'a>)>;

/// The state Flux is given as the `arg` of a message handler.
///
/// A message handler can be destroyed while its own callback is running (e.g., a request
/// handler that drops the last owner of its handler once it has replied), and C frees the
/// handler immediately. The closure therefore must not be owned by the handler wrapper. It
/// lives in this reference-counted cell, which the trampoline holds its own reference to for
/// the duration of each invocation.
pub(crate) struct HandlerCallbackCell {
    callback: RefCell<MsgHandlerCallback>,
    alive: Rc<Cell<bool>>,
}

impl HandlerCallbackCell {
    pub(crate) fn new(callback: MsgHandlerCallback) -> Rc<Self> {
        Rc::new(Self {
            callback: RefCell::new(callback),
            alive: Rc::new(Cell::new(true)),
        })
    }

    pub(crate) fn as_arg(self: &Rc<Self>) -> *mut c_void {
        Rc::as_ptr(self) as *mut c_void
    }

    unsafe fn acquire(arg: *mut c_void) -> Rc<Self> {
        unsafe {
            Rc::increment_strong_count(arg as *const Self);
            Rc::from_raw(arg as *const Self)
        }
    }

    fn try_borrow_mut(&self) -> Option<std::cell::RefMut<'_, MsgHandlerCallback>> {
        self.callback.try_borrow_mut().ok()
    }
}

pub(crate) extern "C" fn msg_handler_trampoline(
    h: *mut flux_t,
    mh: *mut flux_msg_handler_t,
    msg: *const flux_msg_t,
    arg: *mut c_void,
) {
    if arg.is_null() {
        return;
    }
    // Hold our own strong reference for the whole invocation. If the callback causes the
    // handler to be destroyed, this keeps the closure it is currently executing alive.
    let cell = unsafe { HandlerCallbackCell::acquire(arg) };
    let handle = if let Ok(fh) = unsafe { FluxHandle::borrow_ptr(h) } {
        fh
    } else {
        return;
    };
    // Flux owns the message for the duration of this invocation.
    let msg = match unsafe { BorrowedMessage::borrow_ptr(msg as *mut flux_msg_t) } {
        Ok(msg_obj) => msg_obj,
        Err(err) => {
            flux_log_error!(
                handle,
                "Error occured while wrapping the flux_msg_t in MessageHandler callback: {}",
                err
            );
            return;
        }
    };
    // The handler wrapper given to the callback only borrows the C handler
    let msg_handler = MsgHandler {
        c_handler: match FluxPtr::create_borrowed(mh) {
            Ok(handler_ptr) => handler_ptr,
            Err(err) => {
                flux_log_error!(
                    handle,
                    "Error occured in wrapping the flux_msg_handler_t in MessageHandler callback: {}",
                    err
                );
                return;
            }
        },
        _cell: None,
        alive: Some(cell.alive.clone()),
    };
    // A handler is not re-entrant: if the callback (indirectly) runs the reactor and the same
    // handler matches again, Rust must not create two overlapping `&mut` to the closure.
    // Fail loudly in the log instead of invoking the callback re-entrantly.
    let Some(mut callback) = cell.try_borrow_mut() else {
        flux_log_error!(
            handle,
            "A MsgHandler callback was invoked re-entrantly; dropping the message"
        );
        return;
    };
    if let Err(e) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let owned_handle = handle.to_owned().expect(
            "Calling FluxHandle::to_owned failed, but it should never fail since flux_incref should never result in the flux_t pointer becoming NULL"
        );
        (callback)(owned_handle, msg_handler, msg)
    })) {
        let panic_msg = if let Some(s) = e.downcast_ref::<&str>() {
            *s
        } else if let Some(s) = e.downcast_ref::<String>() {
            s
        } else {
            "UNKNOWN PANIC"
        };
        flux_log_error!(
            handle,
            "A panic occured in the user-provided Rust callback for a MsgHandler: {}",
            panic_msg
        )
    }
}

pub struct MsgHandler<State: PossiblyDroppablePtr<flux_msg_handler_t> = Owned<flux_msg_handler_t>> {
    pub(crate) c_handler: FluxPtr<flux_msg_handler_t, State>,
    /// A reference to the callback state, so it stays alive for as long as this handler wrapper
    /// does, even though Flux is the one that invokes it.
    pub(crate) _cell: Option<Rc<HandlerCallbackCell>>,
    // Callback-borrowed wrappers share this flag with their owning wrapper. The C handler is
    // destroyed immediately when the last owner drops, so these wrappers must stop using the
    // raw pointer from that point on.
    alive: Option<Rc<Cell<bool>>>,
}

pub type OwnedMsgHandler = MsgHandler<Owned<flux_msg_handler_t>>;
pub type BorrowedMsgHandler<'a> = MsgHandler<Borrowed<'a, flux_msg_handler_t>>;

impl OwnedMsgHandler {
    pub fn new<FhState: PossiblyDroppablePtr<flux_t>>(
        handle: &FluxHandle<FhState>,
        matcher: MessageMatch,
        callback: MsgHandlerCallback,
    ) -> Result<Self> {
        let cell = HandlerCallbackCell::new(callback);
        let c_match: flux_match = (&matcher).into();

        // C is only given a borrowed pointer to the cell. The cell is kept alive by `_cell`
        // below, and by the trampoline for the duration of any invocation. C never frees it.
        let handler_ptr = flux_try!(flux_msg_handler_create(
            handle.h.as_mut_ptr(),
            c_match,
            Some(msg_handler_trampoline),
            cell.as_arg(),
        ))?;

        Ok(Self {
            c_handler: FluxPtr::create_owned(handler_ptr, flux_msg_handler_destroy)?,
            _cell: Some(cell.clone()),
            alive: Some(cell.alive.clone()),
        })
    }
}

impl<State: PossiblyDroppablePtr<flux_msg_handler_t>> MsgHandler<State> {
    fn is_alive(&self) -> bool {
        self.alive.as_ref().is_none_or(|alive| alive.get())
    }

    pub fn start(&mut self) {
        if !self.is_alive() {
            return;
        }
        unsafe {
            flux_msg_handler_start(self.c_handler.as_mut_ptr());
        }
    }

    pub fn stop(&mut self) {
        if !self.is_alive() {
            return;
        }
        unsafe {
            flux_msg_handler_stop(self.c_handler.as_mut_ptr());
        }
    }

    pub fn allow_rolemask(&mut self, rolemask: MessageRolemask) {
        if !self.is_alive() {
            return;
        }
        unsafe {
            flux_msg_handler_allow_rolemask(self.c_handler.as_mut_ptr(), rolemask.bits());
        }
    }

    pub fn deny_rolemask(&mut self, rolemask: MessageRolemask) {
        if !self.is_alive() {
            return;
        }
        unsafe {
            flux_msg_handler_deny_rolemask(self.c_handler.as_mut_ptr(), rolemask.bits());
        }
    }
}

unsafe impl<'a> BorrowFluxPtr for BorrowedMsgHandler<'a> {
    type CType = flux_msg_handler_t;
    type FromRawArgs = ();

    unsafe fn borrow_raw(ptr: *mut Self::CType, _args: Self::FromRawArgs) -> Result<Self> {
        Ok(Self {
            c_handler: FluxPtr::create_borrowed(ptr)?,
            _cell: None,
            alive: None,
        })
    }
}

unsafe impl FromFluxPtr for OwnedMsgHandler {
    type CType = flux_msg_handler_t;
    type FromRawArgs = ();

    unsafe fn from_raw(ptr: *mut Self::CType, _args: Self::FromRawArgs) -> Result<Self> {
        Ok(Self {
            c_handler: FluxPtr::create_owned(ptr, flux_msg_handler_destroy)?,
            _cell: None,
            alive: Some(Rc::new(Cell::new(true))),
        })
    }
}

impl<State: PossiblyDroppablePtr<flux_msg_handler_t>> Drop for MsgHandler<State> {
    fn drop(&mut self) {
        if State::IS_OWNED
            && let Some(alive) = &self.alive
        {
            alive.set(false);
        }
    }
}

unsafe impl<State: PossiblyDroppablePtr<flux_msg_handler_t>> AsFluxPtr for MsgHandler<State> {
    type CType = flux_msg_handler_t;

    fn as_mut_ptr(&self) -> *mut Self::CType {
        if self.is_alive() {
            self.c_handler.as_mut_ptr()
        } else {
            std::ptr::null_mut()
        }
    }
}

pub struct MsgHandlerSpec {
    pub typemask: MessageType,
    pub topic_glob: String,
    pub cb: MsgHandlerCallback,
    pub rolemask: MessageRolemask,
}

impl MsgHandlerSpec {
    pub fn new<F>(
        typemask: MessageType,
        topic_glob: &str,
        callback: F,
        rolemask: MessageRolemask,
    ) -> Self
    where
        F: for<'a> FnMut(OwnedFluxHandle, BorrowedMsgHandler<'a>, BorrowedMessage<'a>)
            + Send
            + 'static,
    {
        Self {
            typemask,
            topic_glob: topic_glob.to_string(),
            cb: Box::new(callback),
            rolemask,
        }
    }

    pub fn as_msg_match(&self) -> Result<MessageMatch> {
        MessageMatch::new(Some(self.typemask), None, Some(self.topic_glob.as_str()))
    }
}

pub struct MsgHandlerVec(Vec<OwnedMsgHandler>);

impl Deref for MsgHandlerVec {
    type Target = [OwnedMsgHandler];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for MsgHandlerVec {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Drop for MsgHandlerVec {
    fn drop(&mut self) {
        for handler in &mut self.0 {
            handler.stop();
        }
    }
}

/// Create and start multiple MsgHandlers from a collection of MsgHandlerSpecs.
///
/// This function does the same thing `flux_msg_handler_addvec_ex` from the C API.
///
/// Note: because `flux_msg_handler_destroy` is called automatically by MsgHandler::drop, there is no
/// equivalent to the `flux_msg_handler_delvec` from the C API. Simply call `drop` on the `Vec` returned
/// from this function to achieve the same thing.
pub fn add_handler_vec<I>(
    handle: &FluxHandle,
    specs: I,
    service_name: Option<&str>,
) -> Result<MsgHandlerVec>
where
    I: IntoIterator<Item = MsgHandlerSpec>,
{
    Ok(MsgHandlerVec(
        specs
            .into_iter()
            .map(|spec| -> Result<MsgHandler> {
                let mut matcher = spec.as_msg_match()?;
                if let Some(sn) = service_name
                    && let Some(tg) = matcher.topic_glob
                {
                    matcher.topic_glob =
                        Some(CString::new(format!("{}.{}", sn, tg.to_string_lossy()))?);
                }
                let mut handler = MsgHandler::new(handle, matcher, spec.cb)?;
                handler.allow_rolemask(spec.rolemask);
                handler.start();
                Ok(handler)
            })
            .collect::<Result<Vec<OwnedMsgHandler>>>()?,
    ))
}
