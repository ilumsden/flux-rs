//! Thread-affine request handlers with runtime-independent worker scheduling.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;

use flux_sys::core::{FLUX_O_NONBLOCK, flux_flags_get};

use super::ShutdownToken;
use crate::error::{FluxError, Result};
use crate::flux_log_error;
use crate::flux_ptr_management::PossiblyDroppablePtr;
use crate::handle::OwnedFluxHandle;
use crate::msg::{MessageMatch, MessageRolemask, MessageType};
use crate::msg_handler::OwnedMsgHandler;
use crate::request::{BorrowedRequest, OwnedRequest, Request};

// async-channel allocates its bounded queue eagerly for each request.
// TODO consider making these configurable through either arguments or env vars
const MAX_QUEUE_CAPACITY: usize = 65_536;
pub(super) const DRAIN_BATCH_SIZE: usize = 64;

/// Runtime adapter for tasks spawned by an asynchronous request handler.
///
/// Local tasks must execute and be dropped on the Flux reactor thread. Worker
/// tasks may run elsewhere and must not be run synchronously by `spawn_worker`:
/// a worker can wait for the local response task to drain its bounded queue.
/// Both methods detach the task; stopping the executor may drop it. Adapters
/// should retain no Flux objects in worker tasks.
pub trait LocalSpawner: 'static {
    fn spawn_local(&self, future: Pin<Box<dyn Future<Output = ()> + 'static>>);
    fn spawn_worker(&self, future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>);
}

pub(super) enum Item {
    Response(Option<Vec<u8>>),
    Finished(Result<()>),
}

/// A bounded, single-producer stream of raw response payloads.
///
/// `send` waits for space without blocking a worker thread. It returns `false`
/// when the handler or driver is cancelled, or the local response task stops.
/// Workers should stop promptly when this happens. Cancellation is cooperative:
/// a worker that does unrelated work indefinitely cannot be forcibly stopped.
/// Streaming handler queue capacity must be between 1 and 65,536 responses;
/// the queue storage is allocated for each request.
pub struct StreamSender(async_channel::Sender<Option<Vec<u8>>>);

impl StreamSender {
    pub async fn send(&mut self, payload: Option<Vec<u8>>) -> bool {
        self.0.send(payload).await.is_ok()
    }

    /// Send from a blocking worker, waiting until capacity is available.
    ///
    /// Only call this on a blocking worker, never on the reactor/owner thread:
    /// blocking that thread can prevent the response task from draining the queue.
    pub fn blocking_send(&mut self, payload: Option<Vec<u8>>) -> bool {
        self.0.send_blocking(payload).is_ok()
    }

    /// Whether the local response task has stopped receiving responses.
    pub fn is_closed(&self) -> bool {
        self.0.is_closed()
    }
}

pub(super) struct Receiver {
    responses: async_channel::Receiver<Option<Vec<u8>>>,
    completion: async_channel::Receiver<Result<()>>,
    batch_count: usize,
}

impl Receiver {
    pub(super) async fn recv(&mut self) -> Option<Item> {
        if self.batch_count == DRAIN_BATCH_SIZE {
            self.batch_count = 0;
            // Force one Pending poll so an always-ready queue cannot monopolize
            // the local executor. No runtime-specific yield primitive is needed.
            let mut yielded = false;
            poll_fn(|cx| {
                if yielded {
                    Poll::Ready(())
                } else {
                    yielded = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
        }
        match self.responses.recv().await {
            Ok(payload) => {
                self.batch_count += 1;
                Some(Item::Response(payload))
            }
            Err(_) => self.completion.try_recv().ok().map(Item::Finished),
        }
    }
}

// Owns completion independently of the public sender, which may escape into
// another task. Closing responses on every exit prevents an escaped sender from
// keeping the request alive after completion, cancellation, or a worker panic.
pub(super) struct Completion {
    responses: async_channel::Sender<Option<Vec<u8>>>,
    result: async_channel::Sender<Result<()>>,
}

impl Completion {
    pub(super) fn finish(&self, result: Result<()>) {
        // This private channel has room for exactly one result and never blocks.
        let _ = self.result.try_send(result);
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        self.responses.close();
    }
}

#[derive(Clone)]
struct LocalCancellation {
    sender: async_channel::Sender<()>,
    receiver: async_channel::Receiver<()>,
}

impl LocalCancellation {
    fn new() -> Self {
        let (sender, receiver) = async_channel::bounded(1);
        Self { sender, receiver }
    }
}

impl ShutdownToken for LocalCancellation {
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

struct CancelOnDrop(LocalCancellation);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub(super) fn channel(capacity: usize) -> (StreamSender, Receiver, Completion) {
    let (responses, response_receiver) = async_channel::bounded(capacity);
    let (result, completion_receiver) = async_channel::bounded(1);
    (
        StreamSender(responses.clone()),
        Receiver {
            responses: response_receiver,
            completion: completion_receiver,
            batch_count: 0,
        },
        Completion { responses, result },
    )
}

/// Owns a started handler. Dropping it stops matching and cancels pending replies
/// with `ECANCELED` while the driver is running. During driver shutdown, replies
/// are best effort and may be discarded. A retained handler rejects new requests
/// with `ECANCELED` if its reactor is driven after driver shutdown.
/// Keep it on the reactor thread and alive for as long as requests are accepted.
pub struct AsyncHandler {
    handler: OwnedMsgHandler,
    shutdown: LocalCancellation,
    _local: Rc<()>,
}

impl Drop for AsyncHandler {
    fn drop(&mut self) {
        self.handler.stop();
        self.shutdown.cancel();
    }
}

fn report_error<State: PossiblyDroppablePtr<flux_sys::core::flux_msg_t>>(
    handle: &OwnedFluxHandle,
    request: &Request<State>,
    error: &FluxError,
) {
    if request.is_noresponse() {
        return;
    }
    // Flux error strings are C strings; avoid losing the response for embedded NULs.
    let message = error.to_string().replace('\0', "\\0");
    // Responses use a blocking Flux handle: transport backpressure can block the
    // reactor thread. A send failure is logged, with no unsafe retry of a response
    // that may already have been partially transmitted.
    if let Err(err) = handle.respond_raw_error(request, error.to_errno(), Some(&message)) {
        flux_log_error!(handle, "Failed to send async handler error: {}", err);
    }
}

async fn drain(
    handle: OwnedFluxHandle,
    request: OwnedRequest,
    mut receiver: Receiver,
    local_shutdown: LocalCancellation,
    driver_shutdown: impl ShutdownToken,
    streaming: bool,
    _worker_cancel: CancelOnDrop,
) {
    enum Event {
        DriverCancelled,
        HandlerCancelled,
        Item(Option<Item>),
    }
    loop {
        let mut next = Box::pin(receiver.recv());
        let mut local_cancel = Box::pin(local_shutdown.cancelled());
        let mut driver_cancel = Box::pin(driver_shutdown.cancelled());
        let item = poll_fn(|cx| {
            if driver_cancel.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Event::DriverCancelled);
            }
            if local_cancel.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Event::HandlerCancelled);
            }
            next.as_mut().poll(cx).map(Event::Item)
        })
        .await;
        drop(next);
        match item {
            Event::DriverCancelled => return,
            Event::HandlerCancelled => {
                if !driver_shutdown.is_cancelled() {
                    report_error(
                        &handle,
                        &request,
                        &FluxError::Io(std::io::Error::from_raw_os_error(libc::ECANCELED)),
                    );
                }
                return;
            }
            Event::Item(Some(Item::Response(payload))) => {
                if !request.is_noresponse()
                    && let Err(err) = handle.respond_raw(&request, payload.as_deref())
                {
                    // TODO: expose response failure teardown to handler owners.
                    flux_log_error!(handle, "Failed to send async handler response: {}", err);
                    return;
                }
                if !streaming {
                    return;
                }
            }
            Event::Item(Some(Item::Finished(result))) => {
                match result {
                    Err(err) => report_error(&handle, &request, &err),
                    Ok(()) if streaming => {
                        if !request.is_noresponse()
                            && let Err(err) =
                                handle.respond_raw_error(&request, libc::ENODATA, None)
                        {
                            flux_log_error!(handle, "Failed to end async response stream: {}", err);
                        }
                    }
                    // This branch should never happen because non-streaming callbacks use a controlled
                    // path below that should always trigger the !streaming return above.
                    Ok(()) => report_error(
                        &handle,
                        &request,
                        &FluxError::Logic("worker completed without a response".into()),
                    ),
                }
                return;
            }
            Event::Item(None) => {
                report_error(
                    &handle,
                    &request,
                    &FluxError::Io(std::io::Error::from_raw_os_error(libc::EIO)),
                );
                return;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn register<D, Decode, Work, Fut>(
    handle: &OwnedFluxHandle,
    mut matcher: MessageMatch,
    rolemask: MessageRolemask,
    spawner: Rc<dyn LocalSpawner>,
    driver_shutdown: impl ShutdownToken,
    capacity: usize,
    streaming: bool,
    decode: Decode,
    work: Work,
) -> Result<AsyncHandler>
where
    D: Send + 'static,
    Decode: Fn(&BorrowedRequest<'_>) -> Result<D> + 'static,
    Work: Fn(D, StreamSender) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    if capacity == 0 {
        return Err(FluxError::Logic(
            "async handler queue capacity must be positive".into(),
        ));
    }
    if capacity > MAX_QUEUE_CAPACITY {
        return Err(FluxError::Logic(format!(
            "async handler queue capacity must not exceed {MAX_QUEUE_CAPACITY}"
        )));
    }
    // The nonblocking local connector can retain partial-write state on EAGAIN.
    // flux_respond_raw creates a new response on each call, so calling it again
    // is not a safe way to resume the previous response. Reject all nonblocking
    // handles here because the connector is not restricted to the local one.
    if unsafe { flux_flags_get(handle.h.as_mut_ptr()) } & FLUX_O_NONBLOCK as i32 != 0 {
        return Err(FluxError::Logic(
            "async request handlers require a blocking Flux handle".into(),
        ));
    }
    let local_shutdown = LocalCancellation::new();
    let callback_shutdown = local_shutdown.clone();
    let work = Arc::new(work);
    matcher.set_typemask(Some(MessageType::REQUEST));
    let mut handler = OwnedMsgHandler::new(
        handle,
        matcher,
        Box::new(move |handle, _, msg| {
            let request: BorrowedRequest<'_> = msg.into();
            if callback_shutdown.is_cancelled() || driver_shutdown.is_cancelled() {
                report_error(
                    &handle,
                    &request,
                    &FluxError::Io(std::io::Error::from_raw_os_error(libc::ECANCELED)),
                );
                return;
            }
            if !request.is_noresponse() && streaming != request.is_streaming() {
                report_error(
                    &handle,
                    &request,
                    &FluxError::Io(std::io::Error::from_raw_os_error(libc::EPROTO)),
                );
                return;
            }
            let data =
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| decode(&request))) {
                    Ok(Ok(data)) => data,
                    Ok(Err(err)) => {
                        report_error(&handle, &request, &err);
                        return;
                    }
                    Err(_) => {
                        report_error(
                            &handle,
                            &request,
                            &FluxError::Io(std::io::Error::from_raw_os_error(libc::EIO)),
                        );
                        return;
                    }
                };
            // The response task outlives this callback. Retain the original message's
            // native reference after decoding; this does not copy its payload.
            let request: OwnedRequest = request.msg.to_owned().into();
            let (sender, receiver, completion) = channel(capacity);
            let work = work.clone();
            let worker_shutdown = LocalCancellation::new();
            spawner.spawn_local(Box::pin(drain(
                handle,
                request,
                receiver,
                callback_shutdown.clone(),
                driver_shutdown.clone(),
                streaming,
                CancelOnDrop(worker_shutdown.clone()),
            )));
            let local_shutdown = callback_shutdown.clone();
            let driver_shutdown = driver_shutdown.clone();
            spawner.spawn_worker(Box::pin(async move {
                // Captured before the future is first polled, so even a task
                // dropped by the executor without being polled closes the queue.
                let completion = completion;
                let mut worker = Box::pin(async move { work(data, sender).await });
                let mut local_cancel = Box::pin(local_shutdown.cancelled());
                let mut driver_cancel = Box::pin(driver_shutdown.cancelled());
                let mut worker_cancel = Box::pin(worker_shutdown.cancelled());
                let result = poll_fn(|cx| {
                    if local_cancel.as_mut().poll(cx).is_ready()
                        || driver_cancel.as_mut().poll(cx).is_ready()
                        || worker_cancel.as_mut().poll(cx).is_ready()
                    {
                        return Poll::Ready(None);
                    }
                    worker.as_mut().poll(cx).map(Some)
                })
                .await;
                if let Some(result) = result {
                    completion.finish(result);
                }
            }));
        }),
    )?;
    handler.allow_rolemask(rolemask);
    handler.start();
    Ok(AsyncHandler {
        handler,
        shutdown: local_shutdown,
        _local: Rc::new(()),
    })
}

/// Register a one-shot raw request handler.
///
/// `decode` runs on the reactor thread and may borrow the request only while it
/// executes. It must return owned, `Send` data. `work` runs as a worker future;
/// only its payload or error crosses back to the local Flux response task.
/// The provided shutdown token should be the driver's token. The matcher is
/// restricted to request messages regardless of its supplied type mask.
/// Registration rejects nonblocking Flux handles because a partial response
/// cannot be retried safely. The handle must remain blocking after registration.
/// Streaming requests are rejected with `EPROTO`, except no-response requests.
pub fn register_oneshot<D, Decode, Work, Fut>(
    handle: &OwnedFluxHandle,
    matcher: MessageMatch,
    rolemask: MessageRolemask,
    spawner: Rc<dyn LocalSpawner>,
    shutdown: impl ShutdownToken,
    decode: Decode,
    work: Work,
) -> Result<AsyncHandler>
where
    D: Send + 'static,
    Decode: Fn(&BorrowedRequest<'_>) -> Result<D> + 'static,
    Work: Fn(D) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Option<Vec<u8>>>> + Send + 'static,
{
    let work = Arc::new(work);
    register(
        handle,
        matcher,
        rolemask,
        spawner,
        shutdown,
        1,
        false,
        decode,
        move |data, mut sender| {
            let work = work.clone();
            async move {
                match work(data).await {
                    Ok(payload) => {
                        sender.send(payload).await;
                        Ok(())
                    }
                    Err(err) => Err(err),
                }
            }
        },
    )
}

/// Register a streaming raw request handler with bounded worker-to-local buffering.
///
/// Workers send zero or more payloads using `StreamSender` and return a result.
/// Successful completion sends Flux's `ENODATA` stream terminator. Non-streaming
/// requests are rejected with `EPROTO`, except no-response requests, which still
/// execute but do not receive any response. A dropped worker yields `EIO`.
/// Capacity must be between 1 and 65,536 responses, inclusive; queue storage is
/// allocated per request.
#[allow(clippy::too_many_arguments)]
pub fn register_streaming<D, Decode, Work, Fut>(
    handle: &OwnedFluxHandle,
    matcher: MessageMatch,
    rolemask: MessageRolemask,
    spawner: Rc<dyn LocalSpawner>,
    shutdown: impl ShutdownToken,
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
    register(
        handle, matcher, rolemask, spawner, shutdown, capacity, true, decode, work,
    )
}
