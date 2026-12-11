use std::ffi::CStr;

use flux_sys::core::flux_t;

use crate::error::{FluxError, Result};
use crate::flux_ptr_management::PossiblyDroppablePtr;
use crate::handle::FluxHandle;
use crate::msg::{MessageMatch, MessageType};
use crate::msg_handler::{MsgHandler, OwnedMsgHandler};

use super::ShutdownToken;

pub(super) fn shutdown_topic(name: &str) -> Result<String> {
    // Flux matches topic_glob with glob syntax. Reject metacharacters rather than
    // accidentally intercepting messages intended for another module.
    if name.is_empty()
        || name
            .bytes()
            .any(|b| matches!(b, b'*' | b'?' | b'[' | b']' | b'\\'))
    {
        return Err(FluxError::Logic(
            "Invalid module name for shutdown handler".into(),
        ));
    }
    Ok(format!("{name}.shutdown"))
}

/// Override the broker module's default shutdown handler with a cancellation signal.
///
/// Register this after Flux's default module handlers. The newly created handler
/// takes precedence for the exact `<module-name>.shutdown` request; the other
/// default handlers remain installed. The callback cancels `token` and sends no
/// response, as broker shutdown requests do not expect one. Keep the returned
/// started handler alive until shutdown processing has finished. Dropping it
/// restores the previous shutdown handler.
///
/// # Safety
///
/// If `flux::name` exists in the handle's aux storage, it must point to a live,
/// NUL-terminated C string for the duration of this call, as provided by the
/// Flux broker module loader. It must not be replaced concurrently. Do not use
/// this with a handle where application code has stored another type under that key.
pub unsafe fn override_shutdown_handler<State: PossiblyDroppablePtr<flux_t>, T: ShutdownToken>(
    handle: &FluxHandle<State>,
    token: T,
) -> Result<OwnedMsgHandler> {
    let raw_name = handle.get_aux_raw("flux::name")?;
    // SAFETY: the caller guarantees that the aux value is a valid C string.
    let name = unsafe { CStr::from_ptr(raw_name.cast()) }.to_str()?;
    let topic = shutdown_topic(name)?;
    let matcher = MessageMatch::new(Some(MessageType::REQUEST), None, Some(&topic))?;
    let mut handler = MsgHandler::new(handle, matcher, Box::new(move |_, _, _| token.cancel()))?;
    handler.start();
    Ok(handler)
}
