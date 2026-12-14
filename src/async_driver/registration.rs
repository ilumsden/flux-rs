use std::future::Future;

use super::{AsyncDriver, AsyncHandler, StreamSender};
use crate::error::Result;
use crate::msg::{MessageMatch, MessageRolemask};
use crate::request::BorrowedRequest;

/// Registers asynchronous request handlers with a driver.
///
/// Keep the returned handler guard alive while the registration is needed.
/// Blocking handlers may be unavailable depending on the driver's scheduler.
/// Decoders receive a borrowed request on the reactor thread and must return
/// owned `Send` data for the worker. The request cannot escape the decoder.
pub trait AsyncHandlerDriver: AsyncDriver {
    /// Register a one-shot handler that runs its worker asynchronously.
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
        Fut: Future<Output = Result<Option<Vec<u8>>>> + Send + 'static;

    /// Register a bounded streaming handler; successful completion sends ENODATA.
    ///
    /// Capacity must be in `1..=65_536`; queue storage is allocated per request.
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
        Fut: Future<Output = Result<()>> + Send + 'static;

    /// Register a blocking one-shot handler, if the driver supports one.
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
        Work: Fn(D) -> Result<Option<Vec<u8>>> + Send + Sync + 'static;

    /// Register a bounded blocking stream handler, if the driver supports one.
    ///
    /// Capacity must be in `1..=65_536`; queue storage is allocated per request.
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
        Work: Fn(D, StreamSender) -> Result<()> + Send + Sync + 'static;
}
