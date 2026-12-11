#![cfg_attr(all(not(feature = "smol"), not(feature = "tokio")), allow(dead_code))]

mod base;
mod handler;
mod registration;
mod shutdown;

#[cfg(feature = "tokio")]
mod tokio;

#[cfg(feature = "smol")]
mod smol;

#[cfg(test)]
mod tests;

pub use self::base::{AsyncDriver, ShutdownToken};
pub use self::handler::{AsyncHandler, StreamSender};
pub use self::registration::AsyncHandlerDriver;
pub use self::shutdown::override_shutdown_handler;

#[cfg(feature = "tokio")]
pub use self::tokio::TokioDriver;
#[cfg(feature = "tokio")]
pub use tokio_util::sync::CancellationToken as TokioShutdownToken;

#[cfg(feature = "smol")]
pub use self::smol::{SmolDriver, SmolShutdownToken};
