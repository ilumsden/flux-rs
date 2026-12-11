use std::future::Future;
#[cfg(feature = "tokio")]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::time::Duration;

use convert_case::ccase;

use crate::duration::FluxDuration;
use crate::error::{FluxError, Result};
use crate::handle::{OwnedFluxHandle, PollEvents};
use crate::reactor::ReactorFlags;

/// Lifecycle shared by the runtime-specific, thread-affine Flux drivers.
///
/// A driver and all Flux objects it owns must remain on the thread which drives
/// the reactor. `start` schedules processing; the caller must drive the local
/// executor (for example by calling `wait` or `run`) for it to make progress.
pub trait AsyncDriver {
    type Shutdown: ShutdownToken;

    /// Return a clone of this driver's cancellation signal.
    fn shutdown_token(&self) -> Self::Shutdown;
    fn initialize(&mut self, handle: OwnedFluxHandle) -> Result<()>;
    fn start(&mut self) -> Result<()>;
    fn stop(&mut self) -> Result<()>;
    fn is_running(&self) -> bool;
    fn wait(&mut self) -> Result<()>;

    fn run(&mut self) -> Result<()> {
        self.start()?;
        self.wait()
    }
}

/// A runtime-independent interface to a cloneable shutdown signal.
///
/// Cancelling is idempotent, wakes all current waiters, and is observed by
/// waiters registered after cancellation. No Flux object is held in the token.
/// Import this trait to call its methods on `SmolShutdownToken`.
pub trait ShutdownToken: Clone + Send + Sync + 'static {
    fn cancel(&self);
    fn is_cancelled(&self) -> bool;
    fn cancelled(&self) -> impl Future<Output = ()> + Send;
}

#[cfg(feature = "tokio")]
pub(super) struct RawFdWrapper(pub RawFd);

#[cfg(feature = "tokio")]
impl AsRawFd for RawFdWrapper {
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

#[cfg(feature = "tokio")]
impl AsFd for RawFdWrapper {
    fn as_fd(&self) -> BorrowedFd<'_> {
        unsafe { BorrowedFd::borrow_raw(self.0) }
    }
}

pub(super) fn get_default_reactor_sleep_duration(driver_name: &str) -> Duration {
    let name = format!(
        "FLUX_CORE_RS_{}_DRIVER_REACTOR_SLEEP",
        ccase!(constant, driver_name)
    );
    if let Ok(val) = std::env::var(name) {
        let parsed = f64::try_from(FluxDuration::from(val.as_str()));
        if let Ok(seconds) = parsed
            && seconds.is_finite()
            && seconds > 0.0
            && let Ok(duration) = Duration::try_from_secs_f64(seconds)
            && !duration.is_zero()
        {
            return duration;
        }
        eprintln!("Invalid reactor sleep duration, defaulting to 50ms");
    }
    Duration::from_millis(50)
}

pub(super) fn validate_reactor_sleep_duration(duration: Duration) -> Result<()> {
    if duration.is_zero() || duration == Duration::MAX {
        return Err(FluxError::Logic(
            "Reactor sleep duration must be nonzero and finite".into(),
        ));
    }
    Ok(())
}

pub(super) fn process_readable_event_for_async(
    handle: &OwnedFluxHandle,
    check_poll_events: bool,
) -> Result<()> {
    let mut reactor = handle.get_reactor()?.to_owned()?;
    let pollevents = check_poll_events
        .then(|| handle.get_pollevents())
        .transpose()?;
    if pollevents.is_some_and(|events| events.contains(PollEvents::POLLERR)) {
        return Err(FluxError::Logic("Flux handle experienced a POLLERR".into()));
    }
    if let Some(events) = pollevents {
        if events.intersects(PollEvents::POLLIN | PollEvents::POLLOUT) {
            reactor.run(ReactorFlags::NOWAIT)?;
        }
    } else {
        reactor.run(ReactorFlags::NOWAIT)?;
    }
    Ok(())
}
