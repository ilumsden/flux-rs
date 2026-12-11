use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};

use bitflags::bitflags;
use errno::{Errno, set_errno};
use flux_sys::core::{
    FLUX_POLLIN, FLUX_REACTOR_NOWAIT, FLUX_REACTOR_ONCE, flux_fd_watcher_create,
    flux_reactor_create, flux_reactor_destroy, flux_reactor_incref, flux_reactor_now,
    flux_reactor_now_update, flux_reactor_run, flux_reactor_stop, flux_reactor_stop_error,
    flux_reactor_t, flux_reactor_time, flux_watcher_destroy, flux_watcher_start, flux_watcher_t,
};

use crate::error::{FluxError, Result, flux_try};
use crate::flux_ptr_management::{
    AsFluxPtr, BorrowFluxPtr, Borrowed, FluxPtr, FromFluxPtr, IntoFluxPtr, Owned,
    PossiblyDroppablePtr, define_as_flux_ptr_body, define_into_flux_ptr_body,
};

bitflags! {
    #[repr(transparent)]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct ReactorFlags: u32 {
        const NONE = 0;
        const NOWAIT = FLUX_REACTOR_NOWAIT;
        const ONCE = FLUX_REACTOR_ONCE;
    }
}

pub struct Reactor<State: PossiblyDroppablePtr<flux_reactor_t> = Owned<flux_reactor_t>> {
    pub(crate) c_reactor: FluxPtr<flux_reactor_t, State>,
}

pub type OwnedReactor = Reactor<Owned<flux_reactor_t>>;
pub type BorrowedReactor<'a> = Reactor<Borrowed<'a, flux_reactor_t>>;

impl OwnedReactor {
    pub fn new() -> Result<Self> {
        let reactor_ptr = flux_try!(flux_reactor_create(0))?;
        Ok(Self {
            c_reactor: FluxPtr::create_owned(reactor_ptr, flux_reactor_destroy)?,
        })
    }
}

impl<State: PossiblyDroppablePtr<flux_reactor_t>> Reactor<State> {
    pub fn to_owned(&self) -> Result<OwnedReactor> {
        unsafe {
            flux_reactor_incref(self.c_reactor.as_mut_ptr());
        }
        Ok(Reactor {
            c_reactor: FluxPtr::create_owned(self.c_reactor.as_mut_ptr(), flux_reactor_destroy)?,
        })
    }

    pub fn run(&mut self, flags: ReactorFlags) -> Result<()> {
        flux_try!(empty_ok flux_reactor_run(
            self.c_reactor.as_mut_ptr(),
            flags.bits() as _
        ))
    }

    pub fn stop(&mut self, error_code: Option<std::io::Error>) -> Result<()> {
        if let Some(ec) = error_code
            && let Some(raw_errno_val) = ec.raw_os_error()
        {
            set_errno(Errno(raw_errno_val));
            unsafe {
                flux_reactor_stop_error(self.c_reactor.as_mut_ptr());
            }
            return Ok(());
        }
        unsafe {
            flux_reactor_stop(self.c_reactor.as_mut_ptr());
        }
        Ok(())
    }

    /// Get the current reactor time.
    ///
    /// *Note*: Flux's reactors are based on libev. For more information, see
    /// the documentation for `ev_now`.
    pub fn now(&self) -> Result<f64> {
        Ok(unsafe { flux_reactor_now(self.c_reactor.as_mut_ptr()) })
    }

    /// Update the current reactor time.
    ///
    /// *Note*: Flux's reactors are based on libev. For more information, see
    /// the documentation for `ev_now_update`.
    pub fn now_update(&mut self) -> Result<()> {
        unsafe { flux_reactor_now_update(self.c_reactor.as_mut_ptr()) }
        Ok(())
    }

    /// Get the current system time.
    ///
    /// *Note*: Flux's reactors are based on libev. For more information, see
    /// the documentation for `ev_time`.
    pub fn time(&self) -> f64 {
        unsafe { flux_reactor_time() }
    }
}

impl Clone for OwnedReactor {
    fn clone(&self) -> Self {
        self.to_owned().expect(
            "The reactor being cloned has a NULL internal pointer, which shouldn't be possible",
        )
    }
}

unsafe impl<'a> BorrowFluxPtr for BorrowedReactor<'a> {
    type CType = flux_reactor_t;
    type FromRawArgs = ();

    unsafe fn borrow_raw(ptr: *mut Self::CType, _args: Self::FromRawArgs) -> Result<Self> {
        Ok(Self {
            c_reactor: FluxPtr::create_borrowed(ptr)?,
        })
    }
}

unsafe impl FromFluxPtr for OwnedReactor {
    type CType = flux_reactor_t;
    type FromRawArgs = ();

    unsafe fn from_raw(ptr: *mut Self::CType, _args: Self::FromRawArgs) -> Result<Self> {
        Ok(Self {
            c_reactor: FluxPtr::create_owned(ptr, flux_reactor_destroy)?,
        })
    }
}

unsafe impl<State: PossiblyDroppablePtr<flux_reactor_t>> AsFluxPtr for Reactor<State> {
    define_as_flux_ptr_body!(flux_reactor_t, c_reactor);
}

unsafe impl IntoFluxPtr for OwnedReactor {
    define_into_flux_ptr_body!(c_reactor);
}

/// A worker that creates and drives its own thread-confined Flux reactor.
///
/// This cannot drive an existing reactor or futures attached to one. Use
/// [`Self::spawn_with`] to set up work on the worker's reactor. Closing the
/// control socket wakes its fd watcher, which stops the reactor on the worker.
#[derive(Default)]
pub struct FluxReactorThread {
    worker: Option<ReactorWorker>,
    _not_sync: std::marker::PhantomData<std::cell::Cell<()>>,
}

struct ReactorWorker {
    control: UnixStream,
    handle: JoinHandle<Result<()>>,
}

// The watcher and its reactor are only ever accessed by the worker thread.
unsafe extern "C" fn stop_on_control_event(
    reactor: *mut flux_reactor_t,
    _watcher: *mut flux_watcher_t,
    _revents: libc::c_int,
    _arg: *mut libc::c_void,
) {
    unsafe { flux_reactor_stop(reactor) };
}

struct WorkerWatcher(*mut flux_watcher_t);

impl Drop for WorkerWatcher {
    fn drop(&mut self) {
        unsafe { flux_watcher_destroy(self.0) };
    }
}

fn join_worker(handle: JoinHandle<Result<()>>) -> Result<()> {
    handle
        .join()
        .map_err(|_| FluxError::Logic("Flux reactor worker thread panicked".to_string()))?
}

impl FluxReactorThread {
    pub fn new() -> Self {
        Self::default()
    }

    /// Spawn an otherwise empty reactor worker.
    pub fn spawn(&mut self) -> Result<()> {
        self.spawn_with(|_| Ok(()))
    }

    /// Create and configure the reactor on the worker, then run it.
    ///
    /// `setup` runs on the worker and must create all Flux objects there. Its
    /// return value stays alive until the reactor stops and is dropped on the
    /// worker before the reactor. Startup errors are returned to the caller.
    /// The shared reference prevents replacing the reactor after the shutdown
    /// watcher has been registered.
    ///
    /// ```compile_fail
    /// use flux_core::reactor::{FluxReactorThread, Reactor};
    /// let mut worker = FluxReactorThread::new();
    /// worker.spawn_with(|reactor| {
    ///     *reactor = Reactor::new()?;
    ///     Ok(())
    /// }).unwrap();
    /// ```
    pub fn spawn_with<F, T>(&mut self, setup: F) -> Result<()>
    where
        F: FnOnce(&OwnedReactor) -> Result<T> + Send + 'static,
        T: 'static,
    {
        if self.worker.is_some() {
            return Err(FluxError::Logic(
                "Flux reactor worker already started".to_string(),
            ));
        }

        let (control, worker_socket) = UnixStream::pair()?;
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let handle = thread::Builder::new().spawn(move || {
            let initialized = (|| {
                let reactor = OwnedReactor::new()?;
                let watcher = WorkerWatcher(flux_try!(flux_fd_watcher_create(
                    reactor.c_reactor.as_mut_ptr(),
                    worker_socket.as_raw_fd(),
                    FLUX_POLLIN as _,
                    Some(stop_on_control_event),
                    std::ptr::null_mut()
                ))?);
                unsafe { flux_watcher_start(watcher.0) };
                let state = setup(&reactor)?;
                Ok((reactor, watcher, state))
            })();
            match initialized {
                Ok((mut reactor, watcher, state)) => {
                    // If the caller vanished, dropping the socket wakes or avoids
                    // starting the worker rather than leaving it running forever.
                    if ready_tx.send(Ok(())).is_err() {
                        return Ok(());
                    }
                    let result = reactor.run(ReactorFlags::NONE);
                    drop(state);
                    drop(watcher);
                    result
                }
                Err(error) => {
                    let _ = ready_tx.send(Err(error));
                    Ok(())
                }
            }
        })?;

        match ready_rx.recv() {
            Ok(Ok(())) => self.worker = Some(ReactorWorker { control, handle }),
            Ok(Err(error)) => {
                join_worker(handle)?;
                return Err(error);
            }
            Err(_) => {
                join_worker(handle)?;
                return Err(FluxError::Logic(
                    "Flux reactor worker exited during startup".to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Wake the worker, stop its reactor on the worker thread, and join it.
    /// A stopped worker can be spawned again with a new reactor. If called on
    /// the worker itself, this signals shutdown and detaches the worker rather
    /// than joining it; an error is returned because its result is unavailable.
    pub fn stop(&mut self) -> Result<()> {
        if let Some(ReactorWorker { control, handle }) = self.worker.take() {
            drop(control);
            if handle.thread().id() == thread::current().id() {
                drop(handle);
                return Err(FluxError::Logic(
                    "Flux reactor worker cannot join itself; shutdown was requested".to_string(),
                ));
            }
            join_worker(handle)?;
        }
        Ok(())
    }
}

impl Drop for FluxReactorThread {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
