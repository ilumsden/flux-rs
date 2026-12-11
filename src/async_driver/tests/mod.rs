#[cfg(any(feature = "tokio", feature = "smol"))]
mod test_base;
mod test_queue;
mod test_shutdown;

#[cfg(feature = "tokio")]
mod test_tokio;

#[cfg(any(feature = "tokio", feature = "smol"))]
mod test_registration;

#[cfg(feature = "smol")]
mod test_smol;
