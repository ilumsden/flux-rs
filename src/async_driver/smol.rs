use std::future::Future;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::sync::{Arc, Weak as SyncWeak};
use std::time::{Duration, Instant};

use smol::{Executor, LocalExecutor, Task};

use crate::async_driver::base::{
    AsyncDriver, get_default_reactor_sleep_duration, process_readable_event_for_async,
    validate_reactor_sleep_duration,
};
use crate::async_driver::handler::{self, AsyncHandler, LocalSpawner, StreamSender};
use crate::async_driver::{AsyncHandlerDriver, ShutdownToken};
use crate::error::{FluxError, Result};
use crate::handle::OwnedFluxHandle;
use crate::msg::{MessageMatch, MessageRolemask};
use crate::request::BorrowedRequest;

/// Smol-compatible cancellation signal using channel closure as a broadcast.
///
/// The channel never carries messages; closing it wakes all current and future
/// receivers without requiring a runtime or background thread.
#[derive(Clone, Debug)]
pub struct SmolShutdownToken {
    sender: async_channel::Sender<()>,
    receiver: async_channel::Receiver<()>,
}

impl SmolShutdownToken {
    pub fn new() -> Self {
        let (sender, receiver) = async_channel::bounded(1);
        Self { sender, receiver }
    }
}

impl Default for SmolShutdownToken {
    fn default() -> Self {
        Self::new()
    }
}

impl ShutdownToken for SmolShutdownToken {
    fn cancel(&self) {
        self.sender.close();
    }

    fn is_cancelled(&self) -> bool {
        self.sender.is_closed()
    }

    async fn cancelled(&self) {
        let _ = self.receiver.recv().await;
    }
}

struct SmolSpawner {
    executor: Weak<LocalExecutor<'static>>,
    worker: Option<SyncWeak<Executor<'static>>>,
}

impl LocalSpawner for SmolSpawner {
    fn spawn_local(&self, future: Pin<Box<dyn Future<Output = ()> + 'static>>) {
        if let Some(executor) = self.executor.upgrade() {
            executor.spawn(future).detach();
        }
    }

    fn spawn_worker(&self, future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>) {
        match &self.worker {
            Some(worker) => {
                if let Some(executor) = worker.upgrade() {
                    executor.spawn(future).detach();
                }
            }
            None => self.spawn_local(future),
        }
    }
}

/// A thread-affine driver with an exclusively owned Smol local executor.
///
/// `start` prepares the driver; `poll`, `wait` and `run` execute Flux and local
/// tasks on the calling thread. The executor is not exposed, so its private
/// runner queue cannot strand tasks during nested driving. This driver does not
/// use async-io or spawn threads. User tasks using Smol's `Async`, `Timer`, or
/// global executor may independently start helper threads.
///
/// By default handler workers run cooperatively on the local executor. With
/// [`Self::with_worker_executor`], they instead run on the supplied executor,
/// which the caller must drive independently (for example on a thread pool).
/// Neither mode provides a blocking scheduler. All async workers must yield
/// rather than block their executor threads.
///
/// After shutdown or an error, pending local tasks are cancelled and dropped,
/// not drained. Worker cancellation is cooperative: the external executor must
/// continue running to observe it, and a worker that blocks or never yields may
/// outlive the driver. Handler guards remain caller-owned and should be
/// unregistered before releasing the Flux handle. The idle wait checks for externally woken tasks and
/// cancellation at least every millisecond (subject to OS scheduling). Idle
/// polling sleeps at least 100 microseconds even for shorter tick intervals.
pub struct SmolDriver {
    executor: Option<Rc<LocalExecutor<'static>>>,
    worker: Option<Arc<Executor<'static>>>,
    handle: Option<Rc<OwnedFluxHandle>>,
    shutdown: SmolShutdownToken,
    reactor_sleep_duration: Duration,
    started: bool,
    running: bool,
    initialized_reactor: bool,
    pub(crate) fd: Option<i32>,
    next_tick: Option<Instant>,
}

impl SmolDriver {
    pub fn new(executor: LocalExecutor<'static>) -> Self {
        Self::with_sleep_duration(executor, get_default_reactor_sleep_duration("smol"))
    }

    /// Use a caller-driven executor for Send handler futures. The driver does
    /// not drive this executor or create worker threads. Keep it running during
    /// operation and cancellation; dropping or stopping the driver cannot force
    /// a currently running worker to stop.
    pub fn with_worker_executor(
        executor: LocalExecutor<'static>,
        worker: Arc<Executor<'static>>,
    ) -> Self {
        Self::with_worker_executor_and_sleep_duration(
            executor,
            worker,
            get_default_reactor_sleep_duration("smol"),
        )
    }

    /// Use a caller-driven worker executor and an explicit reactor polling interval.
    /// The interval is validated when the driver starts.
    pub fn with_worker_executor_and_sleep_duration(
        executor: LocalExecutor<'static>,
        worker: Arc<Executor<'static>>,
        sleep_duration: Duration,
    ) -> Self {
        let mut driver = Self::with_sleep_duration(executor, sleep_duration);
        driver.worker = Some(worker);
        driver
    }

    pub fn with_sleep_duration(executor: LocalExecutor<'static>, sleep_duration: Duration) -> Self {
        Self {
            executor: Some(Rc::new(executor)),
            worker: None,
            handle: None,
            shutdown: SmolShutdownToken::new(),
            reactor_sleep_duration: sleep_duration,
            started: false,
            running: false,
            initialized_reactor: false,
            fd: None,
            next_tick: None,
        }
    }

    pub fn handle(&self) -> Option<Rc<OwnedFluxHandle>> {
        self.handle.clone()
    }

    /// Queue a local future. After shutdown the future is immediately dropped;
    /// use `Task::fallible` when awaiting a task that may be cancelled.
    pub fn spawn_local<T: 'static>(&self, future: impl Future<Output = T> + 'static) -> Task<T> {
        if !self.shutdown.is_cancelled()
            && let Some(executor) = &self.executor
        {
            return executor.spawn(future);
        }
        let executor = LocalExecutor::new();
        let task = executor.spawn(future);
        drop(executor);
        task
    }

    fn handler_parts(&self) -> Result<(&OwnedFluxHandle, Rc<dyn LocalSpawner>)> {
        if self.shutdown.is_cancelled() {
            return Err(FluxError::Logic("SmolDriver has been cancelled".into()));
        }
        let handle = self.handle.as_deref().ok_or_else(|| {
            FluxError::Logic("SmolDriver must be initialized before registering handlers".into())
        })?;
        let executor = self
            .executor
            .as_ref()
            .ok_or_else(|| FluxError::Logic("SmolDriver local executor has stopped".into()))?;
        Ok((
            handle,
            Rc::new(SmolSpawner {
                executor: Rc::downgrade(executor),
                worker: self.worker.as_ref().map(Arc::downgrade),
            }),
        ))
    }
}

impl AsyncHandlerDriver for SmolDriver {
    /// Register a one-shot handler. The worker runs cooperatively on the local
    /// executor by default, or on the caller-provided worker executor.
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
        let (handle, spawner) = self.handler_parts()?;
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

    /// Register a bounded streaming handler. Workers must yield rather than block.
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
        let (handle, spawner) = self.handler_parts()?;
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

    /// Blocking handlers are unavailable: this driver has no blocking worker
    /// scheduler and never creates one. The callback is not registered or run.
    fn spawn_blocking<D, Decode, Work>(
        &self,
        _matcher: MessageMatch,
        _rolemask: MessageRolemask,
        _decode: Decode,
        _work: Work,
    ) -> Result<AsyncHandler>
    where
        D: Send + 'static,
        Decode: Fn(&BorrowedRequest<'_>) -> Result<D> + 'static,
        Work: Fn(D) -> Result<Option<Vec<u8>>> + Send + Sync + 'static,
    {
        Err(FluxError::Logic(
            "SmolDriver does not support blocking handlers: no blocking scheduler is available"
                .into(),
        ))
    }

    /// Blocking stream handlers are unavailable for the same reason as
    /// [`Self::spawn_blocking`]. The callback is not registered or run.
    fn spawn_blocking_stream<D, Decode, Work>(
        &self,
        _matcher: MessageMatch,
        _rolemask: MessageRolemask,
        _capacity: usize,
        _decode: Decode,
        _work: Work,
    ) -> Result<AsyncHandler>
    where
        D: Send + 'static,
        Decode: Fn(&BorrowedRequest<'_>) -> Result<D> + 'static,
        Work: Fn(D, StreamSender) -> Result<()> + Send + Sync + 'static,
    {
        Err(FluxError::Logic(
            "SmolDriver does not support blocking handlers: no blocking scheduler is available"
                .into(),
        ))
    }
}

impl SmolDriver {
    /// Perform one nonblocking Flux check and run at most one local task.
    pub fn poll(&mut self) -> Result<()> {
        self.poll_once().map(|_| ())
    }

    fn finish(&mut self) {
        self.running = false;
        self.shutdown.cancel();
        // LocalExecutor's Drop cancels every active runnable and drains its
        // queue synchronously. No external executor handle can retain it.
        self.executor.take();
    }

    fn poll_once(&mut self) -> Result<bool> {
        if !self.running {
            if self.shutdown.is_cancelled() {
                self.finish();
            }
            return Ok(false);
        }
        if self.shutdown.is_cancelled() {
            self.finish();
            return Ok(false);
        }
        let result = self.poll_flux();
        if let Err(error) = result {
            self.finish();
            return Err(error);
        }
        if self.shutdown.is_cancelled() {
            self.finish();
            return Ok(false);
        }
        let ran = self.executor.as_ref().expect("running executor").try_tick();
        if self.shutdown.is_cancelled() {
            self.finish();
        }
        Ok(ran)
    }

    fn poll_flux(&mut self) -> Result<()> {
        let handle = self.handle.as_ref().expect("initialized handle");
        if !self.initialized_reactor {
            process_readable_event_for_async(handle, false)?;
            self.initialized_reactor = true;
            if self.shutdown.is_cancelled() {
                return Ok(());
            }
        }
        let mut pfd = libc::pollfd {
            fd: self.fd.expect("running driver has a descriptor"),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: pfd points to one valid pollfd, and timeout zero does not block.
        let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
        if rc < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::Interrupted {
                return Err(error.into());
            }
        }
        if pfd.revents & libc::POLLNVAL != 0 {
            return Err(FluxError::Logic("invalid Flux poll descriptor".into()));
        }
        let readable = pfd.revents & (libc::POLLIN | libc::POLLERR | libc::POLLHUP) != 0;
        let now = Instant::now();
        let timed_out = self.next_tick.is_some_and(|deadline| now >= deadline);
        if readable || timed_out {
            process_readable_event_for_async(handle, readable && !timed_out)?;
        }
        if timed_out {
            self.next_tick = now.checked_add(self.reactor_sleep_duration);
        }
        Ok(())
    }
}

impl AsyncDriver for SmolDriver {
    type Shutdown = SmolShutdownToken;

    fn shutdown_token(&self) -> Self::Shutdown {
        self.shutdown.clone()
    }

    fn initialize(&mut self, handle: OwnedFluxHandle) -> Result<()> {
        if self.started || self.handle.is_some() {
            return Err(FluxError::Logic("SmolDriver is already initialized".into()));
        }
        self.handle = Some(Rc::new(handle));
        Ok(())
    }

    fn start(&mut self) -> Result<()> {
        if self.started {
            return Err(FluxError::Logic("SmolDriver has already started".into()));
        }
        if self.shutdown.is_cancelled() {
            self.finish();
            return Err(FluxError::Logic("SmolDriver has been cancelled".into()));
        }
        validate_reactor_sleep_duration(self.reactor_sleep_duration)?;
        let next_tick = Instant::now()
            .checked_add(self.reactor_sleep_duration)
            .ok_or_else(|| FluxError::Logic("invalid Smol reactor sleep duration".into()))?;
        let handle = self.handle.as_ref().ok_or_else(|| {
            FluxError::Logic("SmolDriver must be initialized before start".into())
        })?;
        let fd = match handle.get_pollfd() {
            Ok(fd) => fd,
            Err(error) => {
                self.finish();
                return Err(error);
            }
        };
        self.fd = Some(fd);
        self.next_tick = Some(next_tick);
        self.started = true;
        self.running = true;
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        self.shutdown.cancel();
        Ok(())
    }

    fn is_running(&self) -> bool {
        self.running
    }

    fn wait(&mut self) -> Result<()> {
        if !self.started && self.shutdown.is_cancelled() {
            self.finish();
        }
        while self.running {
            let mut ran = false;
            for _ in 0..64 {
                let did_run = self.poll_once()?;
                ran |= did_run;
                if !self.running || !did_run {
                    break;
                }
            }
            if self.running && !ran {
                std::thread::sleep(
                    self.reactor_sleep_duration
                        .clamp(Duration::from_micros(100), Duration::from_millis(1)),
                );
            } else if self.running {
                // A permanently self-waking task must not monopolize a core.
                // Sleeping only after a batch preserves normal task throughput.
                std::thread::sleep(Duration::from_micros(100));
            }
        }
        Ok(())
    }
}

impl Drop for SmolDriver {
    fn drop(&mut self) {
        self.finish();
    }
}
