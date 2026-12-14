use std::cell::Cell;
use std::future::Future;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::unix::AsyncFd;
use tokio::runtime::Runtime;
use tokio::task::{JoinHandle, LocalSet};
use tokio_util::sync::CancellationToken;

use crate::async_driver::base::{
    AsyncDriver, RawFdWrapper, get_default_reactor_sleep_duration,
    process_readable_event_for_async, validate_reactor_sleep_duration,
};
use crate::async_driver::handler::{self, AsyncHandler, LocalSpawner, StreamSender};
use crate::async_driver::{AsyncHandlerDriver, ShutdownToken};
use crate::error::{FluxError, Result};
use crate::handle::OwnedFluxHandle;
use crate::msg::{MessageMatch, MessageRolemask};
use crate::request::BorrowedRequest;

impl ShutdownToken for CancellationToken {
    fn cancel(&self) {
        CancellationToken::cancel(self);
    }

    fn is_cancelled(&self) -> bool {
        CancellationToken::is_cancelled(self)
    }

    async fn cancelled(&self) {
        CancellationToken::cancelled(self).await;
    }
}

struct TokioSpawner {
    local_set: Weak<LocalSet>,
    runtime: tokio::runtime::Handle,
}

// Abort blocking jobs that have not started when their supervisor is dropped.
// Tokio cannot abort a blocking closure once it has begun running.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl LocalSpawner for TokioSpawner {
    fn spawn_local(&self, future: Pin<Box<dyn Future<Output = ()> + 'static>>) {
        if let Some(local_set) = self.local_set.upgrade() {
            local_set.spawn_local(future);
        }
    }

    fn spawn_worker(&self, future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>) {
        self.runtime.spawn(future);
    }
}

/// Compatibility with Tokio versions predating `AsyncFd::register`.
///
/// # Safety
/// The descriptor must remain open and refer to the same file description until the
/// returned `AsyncFd` is dropped. An inherent method takes precedence when available.
#[allow(dead_code)]
trait AsyncFdRegisterCompat<T: AsRawFd>: Sized {
    unsafe fn register(inner: T) -> std::io::Result<Self>;
}

impl<T: AsRawFd> AsyncFdRegisterCompat<T> for AsyncFd<T> {
    #[allow(deprecated)]
    unsafe fn register(inner: T) -> std::io::Result<Self> {
        AsyncFd::new(inner)
    }
}

/// Drives a Flux handle on a Tokio `LocalSet` owned by the calling thread.
///
/// `start` queues the task but does not run it. Progress is made only while `wait`
/// or `run` drives the supplied runtime. The runtime must have I/O and time enabled.
/// Once cancelled, this driver cannot be started again.
/// Flux tasks on the local set run on the driving thread, regardless of the
/// runtime flavor. A multi-thread runtime can independently run other tasks on
/// worker threads, and either flavor can have blocking-pool threads.
///
/// Shutdown is terminal, including when requested before `start`. When `wait`
/// finishes, outstanding local tasks (including pending callbacks) are cancelled
/// and dropped on this thread, not drained. Keep handler registrations under
/// caller control and unregister them before releasing the driver or handle.
/// Dropping this driver shuts down its owned runtime in the background: running
/// blocking tasks are not forcibly cancelled and can outlive the driver.
pub struct TokioDriver {
    local_set: Option<Rc<LocalSet>>,
    handle: Option<Rc<OwnedFluxHandle>>,
    reactor_sleep_duration: Duration,
    task_handle: Option<JoinHandle<Result<()>>>,
    running: Rc<Cell<bool>>,
    shutdown: CancellationToken,
    // Drop the local set and its Flux tasks before shutting down the runtime.
    runtime: Option<Runtime>,
}

struct RunningGuard(Rc<Cell<bool>>);

impl Drop for RunningGuard {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

impl TokioDriver {
    pub fn new(runtime: Runtime) -> Self {
        Self::with_sleep_duration(runtime, get_default_reactor_sleep_duration("tokio"))
    }

    /// Construct a driver with an explicit polling interval. Zero and intervals
    /// too large for the platform's clock are rejected by `start`.
    pub fn with_sleep_duration(runtime: Runtime, sleep_duration: Duration) -> Self {
        Self {
            runtime: Some(runtime),
            local_set: Some(Rc::new(LocalSet::new())),
            handle: None,
            reactor_sleep_duration: sleep_duration,
            task_handle: None,
            running: Rc::new(Cell::new(false)),
            shutdown: CancellationToken::new(),
        }
    }

    /// The initialized handle, shared locally for registering Flux callbacks.
    pub fn handle(&self) -> Option<Rc<OwnedFluxHandle>> {
        self.handle.clone()
    }

    /// Return the supplied runtime's flavor; this does not describe its blocking pool.
    pub fn runtime_flavor(&self) -> tokio::runtime::RuntimeFlavor {
        self.runtime
            .as_ref()
            .expect("runtime present")
            .handle()
            .runtime_flavor()
    }

    fn handler_parts(&self, blocking: bool) -> Result<(&OwnedFluxHandle, Rc<dyn LocalSpawner>)> {
        if self.shutdown.is_cancelled() {
            return Err(FluxError::Logic("TokioDriver has been cancelled".into()));
        }
        if blocking && self.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
            return Err(FluxError::Logic(
                "blocking handlers require a multi-thread Tokio runtime".into(),
            ));
        }
        let handle = self.handle.as_deref().ok_or_else(|| {
            FluxError::Logic("TokioDriver must be initialized before registering handlers".into())
        })?;
        let local = self
            .local_set
            .as_ref()
            .ok_or_else(|| FluxError::Logic("TokioDriver local executor has stopped".into()))?;
        let spawner = TokioSpawner {
            local_set: Rc::downgrade(local),
            runtime: self
                .runtime
                .as_ref()
                .expect("runtime present")
                .handle()
                .clone(),
        };
        Ok((handle, Rc::new(spawner)))
    }

    /// Queue a non-`Send` future on this driver's local executor.
    /// It progresses only while the driver is being driven by `wait` or `run`.
    /// After shutdown is requested, the future is dropped without running and
    /// its returned join handle reports cancellation.
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        if !self.shutdown.is_cancelled()
            && let Some(local_set) = &self.local_set
        {
            return local_set.spawn_local(future);
        }
        let local_set = LocalSet::new();
        let task = local_set.spawn_local(future);
        drop(local_set);
        task
    }

    async fn drive_with_reactor_fd(
        handle: Rc<OwnedFluxHandle>,
        reactor_sleep_time: Duration,
        shutdown: CancellationToken,
    ) -> Result<()> {
        if shutdown.is_cancelled() {
            return Ok(());
        }

        let fd = RawFdWrapper(handle.get_pollfd()?);
        // SAFETY: the Flux handle owns this descriptor and is retained by this
        // future until after async_fd is dropped. Flux keeps the descriptor stable.
        #[allow(clippy::useless_conversion)]
        let async_fd = unsafe { AsyncFd::register(fd) }.map_err(std::io::Error::from)?;

        if shutdown.is_cancelled() {
            return Ok(());
        }
        process_readable_event_for_async(&handle, false)?;

        // Keep one timer across readiness events so a continuously readable
        // descriptor cannot postpone reactor timers indefinitely.
        let mut ticker = tokio::time::interval_at(
            tokio::time::Instant::now() + reactor_sleep_time,
            reactor_sleep_time,
        );
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Ok(()),
                _ = ticker.tick() => {
                    process_readable_event_for_async(&handle, false)?;
                }
                guard_res = async_fd.readable() => {
                    let mut guard = guard_res?;
                    process_readable_event_for_async(&handle, true)?;
                    guard.clear_ready();
                }
            }
        }
    }
}

impl AsyncHandlerDriver for TokioDriver {
    /// Register a one-shot handler. Decoding runs locally; the worker runs on
    /// the Tokio runtime and receives only owned data. Keep the returned guard alive.
    fn spawn<D, Decode, Work, Fut>(
        &self,
        matcher: MessageMatch,
        rolemask: MessageRolemask,
        decode: Decode,
        work: Work,
    ) -> Result<AsyncHandler>
    where
        D: Send + 'static,
        Decode: Fn(&BorrowedRequest<'_>) -> Result<D> + 'static,
        Work: Fn(D) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<Vec<u8>>>> + Send + 'static,
    {
        let (handle, spawner) = self.handler_parts(false)?;
        handler::register_oneshot(
            handle,
            matcher,
            rolemask,
            spawner,
            self.shutdown.clone(),
            decode,
            work,
        )
    }

    /// Register a bounded streaming handler; successful completion sends ENODATA.
    fn spawn_stream<D, Decode, Work, Fut>(
        &self,
        matcher: MessageMatch,
        rolemask: MessageRolemask,
        capacity: usize,
        decode: Decode,
        work: Work,
    ) -> Result<AsyncHandler>
    where
        D: Send + 'static,
        Decode: Fn(&BorrowedRequest<'_>) -> Result<D> + 'static,
        Work: Fn(D, StreamSender) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let (handle, spawner) = self.handler_parts(false)?;
        handler::register_streaming(
            handle,
            matcher,
            rolemask,
            spawner,
            self.shutdown.clone(),
            capacity,
            decode,
            work,
        )
    }

    /// Register a blocking one-shot worker. Requires a multi-thread runtime.
    /// A running blocking closure cannot be forcibly cancelled.
    fn spawn_blocking<D, Decode, Work>(
        &self,
        matcher: MessageMatch,
        rolemask: MessageRolemask,
        decode: Decode,
        work: Work,
    ) -> Result<AsyncHandler>
    where
        D: Send + 'static,
        Decode: Fn(&BorrowedRequest<'_>) -> Result<D> + 'static,
        Work: Fn(D) -> Result<Option<Vec<u8>>> + Send + Sync + 'static,
    {
        let (handle, spawner) = self.handler_parts(true)?;
        let runtime = self
            .runtime
            .as_ref()
            .expect("runtime present")
            .handle()
            .clone();
        let work = Arc::new(work);
        handler::register_oneshot(
            handle,
            matcher,
            rolemask,
            spawner,
            self.shutdown.clone(),
            decode,
            move |data| {
                let work = work.clone();
                let mut task = AbortOnDrop(runtime.spawn_blocking(move || work(data)));
                async move {
                    (&mut task.0)
                        .await
                        .map_err(|_| FluxError::Io(std::io::Error::from_raw_os_error(libc::EIO)))?
                }
            },
        )
    }

    /// Register a blocking stream worker. Use `StreamSender::blocking_send` to
    /// wait for bounded capacity; it returns false after shutdown or cancellation.
    /// Requires a multi-thread runtime. Running closures cannot be forcibly stopped.
    fn spawn_blocking_stream<D, Decode, Work>(
        &self,
        matcher: MessageMatch,
        rolemask: MessageRolemask,
        capacity: usize,
        decode: Decode,
        work: Work,
    ) -> Result<AsyncHandler>
    where
        D: Send + 'static,
        Decode: Fn(&BorrowedRequest<'_>) -> Result<D> + 'static,
        Work: Fn(D, StreamSender) -> Result<()> + Send + Sync + 'static,
    {
        let (handle, spawner) = self.handler_parts(true)?;
        let runtime = self
            .runtime
            .as_ref()
            .expect("runtime present")
            .handle()
            .clone();
        let work = Arc::new(work);
        handler::register_streaming(
            handle,
            matcher,
            rolemask,
            spawner,
            self.shutdown.clone(),
            capacity,
            decode,
            move |data, sender| {
                let work = work.clone();
                let mut task = AbortOnDrop(runtime.spawn_blocking(move || work(data, sender)));
                async move {
                    (&mut task.0)
                        .await
                        .map_err(|_| FluxError::Io(std::io::Error::from_raw_os_error(libc::EIO)))?
                }
            },
        )
    }
}

impl AsyncDriver for TokioDriver {
    type Shutdown = CancellationToken;

    fn shutdown_token(&self) -> Self::Shutdown {
        self.shutdown.clone()
    }

    fn initialize(&mut self, handle: OwnedFluxHandle) -> Result<()> {
        if self.handle.is_some() {
            return Err(FluxError::Logic(
                "TokioDriver is already initialized".into(),
            ));
        }
        self.handle = Some(Rc::new(handle));
        Ok(())
    }

    fn start(&mut self) -> Result<()> {
        if self.task_handle.is_some() {
            return Err(FluxError::Logic(
                "TokioDriver task has not been joined".into(),
            ));
        }
        if self.shutdown.is_cancelled() {
            return Err(FluxError::Logic("TokioDriver has been cancelled".into()));
        }
        validate_reactor_sleep_duration(self.reactor_sleep_duration)?;
        if std::time::Instant::now()
            .checked_add(self.reactor_sleep_duration)
            .is_none()
        {
            return Err(FluxError::Logic(
                "Invalid TokioDriver reactor sleep duration".into(),
            ));
        }
        let handle = self.handle.clone().ok_or_else(|| {
            FluxError::Logic("TokioDriver must be initialized before start".into())
        })?;
        let shutdown = self.shutdown.clone();
        let sleep_duration = self.reactor_sleep_duration;
        let local_set = self
            .local_set
            .as_ref()
            .ok_or_else(|| FluxError::Logic("TokioDriver local executor has stopped".into()))?;
        self.running.set(true);
        // Create the guard before spawning so even an unpolled, dropped task clears the flag.
        let guard = RunningGuard(self.running.clone());
        self.task_handle = Some(local_set.spawn_local(async move {
            let _guard = guard;
            Self::drive_with_reactor_fd(handle, sleep_duration, shutdown).await
        }));
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        self.shutdown.cancel();
        Ok(())
    }

    fn is_running(&self) -> bool {
        self.running.get()
    }

    fn wait(&mut self) -> Result<()> {
        if self.task_handle.is_none() {
            if self.shutdown.is_cancelled() {
                // Also dispose of tasks queued before a pre-start stop request.
                self.local_set.take();
            }
            return Ok(());
        }
        // If cancellation was requested before the local executor was driven,
        // do not poll queued application work merely to observe shutdown.
        if self.shutdown.is_cancelled() && self.running.get() {
            self.local_set.take();
            // Dropping the LocalSet drops the unpolled driver task and its
            // running guard on this thread.
            self.task_handle.take();
            return Ok(());
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(FluxError::Logic(
                "TokioDriver::wait cannot run inside a Tokio runtime".into(),
            ));
        }
        // Borrow the join handle until it completes, keeping it available if we
        // cannot enter the runtime. The local set keeps Flux on this thread.
        let result = self.runtime.as_ref().expect("runtime present").block_on(
            self.local_set
                .as_ref()
                .expect("local set present")
                .run_until(self.task_handle.as_mut().expect("checked above")),
        );
        self.task_handle = None;
        self.shutdown.cancel();
        // Close the local executor even when the reactor failed or panicked.
        // Its remaining tasks and their captured Flux objects are dropped here.
        self.local_set.take();
        match result {
            Ok(result) => result,
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(err) => Err(FluxError::Logic(format!(
                "TokioDriver task ended unexpectedly: {err}"
            ))),
        }
    }
}

impl Drop for TokioDriver {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.local_set.take();
        self.handle.take();
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
