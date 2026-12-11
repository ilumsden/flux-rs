use super::super::AsyncHandlerDriver;
use crate::msg::{MessageMatch, MessageRolemask};

// This function type-checks all four methods through the shared trait, and
// each backend instantiates it without requiring a live Flux connection.
fn check_uninitialized<D: AsyncHandlerDriver>(driver: &D) {
    let matcher = || MessageMatch::new(None, None, Some("unused.generic")).unwrap();
    assert!(
        driver
            .spawn(
                matcher(),
                MessageRolemask::ALL,
                |_| Ok(()),
                |_| async { Ok(None) }
            )
            .is_err()
    );
    assert!(
        driver
            .spawn_stream(
                matcher(),
                MessageRolemask::ALL,
                1,
                |_| Ok(()),
                |_, _| async { Ok(()) }
            )
            .is_err()
    );
    assert!(
        driver
            .spawn_blocking(matcher(), MessageRolemask::ALL, |_| Ok(()), |_| Ok(None))
            .is_err()
    );
    assert!(
        driver
            .spawn_blocking_stream(
                matcher(),
                MessageRolemask::ALL,
                1,
                |_| Ok(()),
                |_, _| Ok(())
            )
            .is_err()
    );
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_implements_registration_trait() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    check_uninitialized(&crate::async_driver::TokioDriver::new(runtime));
}

#[cfg(feature = "smol")]
#[test]
fn smol_implements_registration_trait() {
    check_uninitialized(&crate::async_driver::SmolDriver::new(
        smol::LocalExecutor::new(),
    ));
}
