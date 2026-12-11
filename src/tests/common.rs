use crate::handle::{FluxHandle, HandleFlags};

// -----------------------------------------------------------------------------
// Shared Flux handle
//
// Each invocation creates its own handle on the current test thread. Flux
// handles and their aliases cannot safely be shared across test threads.
// -----------------------------------------------------------------------------
/// Open a thread-local `FluxHandle` and pass a reference to `f`.
///
/// Usage (from any test module in the crate):
/// ```ignore
/// use crate::tests::common::with_handle;
///
/// #[test]
/// fn my_test() {
///     with_handle(|handle| {
///         // use handle here
///     });
/// }
/// ```
pub fn with_handle<F, R>(f: F) -> R
where
    F: FnOnce(&FluxHandle) -> R,
{
    let handle = FluxHandle::new_from_str_uri("", HandleFlags::NONE)
        .expect("Failed to open Flux handle for testing");
    f(&handle)
}
