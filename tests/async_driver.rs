#![cfg(feature = "tokio")]

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use flux_core::async_driver::{AsyncDriver, AsyncHandlerDriver, TokioDriver, TokioShutdownToken};
use flux_core::error::FluxError;
use flux_core::handle::{FluxHandle, HandleFlags};
use flux_core::msg::{MessageMatch, MessageRolemask};
use flux_core::reactor::ReactorFlags;
use flux_core::rpc::{AsyncRpc, Rpc, RpcFlags, RpcNodeId};
use flux_core::service::register_service;

fn matcher(topic: &str) -> MessageMatch {
    MessageMatch::new(None, None, Some(topic)).unwrap()
}

fn setup() -> TokioDriver {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut driver = TokioDriver::new(runtime);
    let handle = FluxHandle::new_from_str_uri("", HandleFlags::NONE).unwrap();
    driver.initialize(handle).unwrap();
    driver
}

// Even a failed assertion or timeout inside a detached local task must stop the
// driver, so that the test reports failure rather than hanging indefinitely.
struct StopOnDrop(TokioShutdownToken);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[test]
fn validation_and_current_thread_blocking_rejection() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut driver = TokioDriver::new(runtime);
    assert!(
        driver
            .spawn(
                matcher("unused.*"),
                MessageRolemask::ALL,
                |_| Ok(()),
                |_| async { Ok(None) }
            )
            .is_err()
    );
    driver
        .initialize(FluxHandle::new_from_str_uri("", HandleFlags::NONE).unwrap())
        .unwrap();
    assert!(
        driver
            .spawn_blocking(
                matcher("unused.*"),
                MessageRolemask::ALL,
                |_| Ok(()),
                |_| Ok(None)
            )
            .is_err()
    );
    assert!(
        driver
            .spawn_blocking_stream(
                matcher("unused.*"),
                MessageRolemask::ALL,
                1,
                |_| Ok(()),
                |_, _| Ok(())
            )
            .is_err()
    );
    assert!(
        driver
            .spawn_stream(
                matcher("unused.*"),
                MessageRolemask::ALL,
                0,
                |_| Ok(()),
                |_, _| async { Ok(()) }
            )
            .is_err()
    );
    let result = driver.spawn_stream(
        matcher("unused.*"),
        MessageRolemask::ALL,
        usize::MAX,
        |_| Ok(()),
        |_, _| async { Ok(()) },
    );
    assert!(matches!(result, Err(FluxError::Logic(message)) if message.contains("65536")));
    assert!(
        driver
            .spawn_stream(
                matcher("unused.*"),
                MessageRolemask::ALL,
                65_537,
                |_| Ok(()),
                |_, _| async { Ok(()) },
            )
            .is_err()
    );
    let max_capacity_handler = driver
        .spawn_stream(
            matcher("unused.*"),
            MessageRolemask::ALL,
            65_536,
            |_| Ok(()),
            |_, _| async { Ok(()) },
        )
        .unwrap();
    drop(max_capacity_handler);
    driver.stop().unwrap();
    assert!(
        driver
            .spawn(
                matcher("unused.*"),
                MessageRolemask::ALL,
                |_| Ok(()),
                |_| async { Ok(None) }
            )
            .is_err()
    );
}

#[test]
fn nonblocking_handle_is_rejected_for_rpc_handlers() {
    let mut driver = TokioDriver::new(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap(),
    );
    driver
        .initialize(FluxHandle::new_from_str_uri("", HandleFlags::NONBLOCK).unwrap())
        .unwrap();
    assert!(
        driver
            .spawn(
                matcher("unused.one"),
                MessageRolemask::ALL,
                |_| Ok(()),
                |_| async { Ok(None) }
            )
            .is_err()
    );
    assert!(
        driver
            .spawn_stream(
                matcher("unused.stream"),
                MessageRolemask::ALL,
                1,
                |_| Ok(()),
                |_, _| async { Ok(()) }
            )
            .is_err()
    );
}

#[test]
fn driver_drop_destroys_local_tasks_with_handler_still_alive() {
    struct Mark(Rc<Cell<bool>>);
    impl Drop for Mark {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let driver = setup();
    let guard = driver
        .spawn(
            matcher("rust-unregistered.test"),
            MessageRolemask::ALL,
            |_| Ok(()),
            |_| async { Ok(None) },
        )
        .unwrap();
    let dropped = Rc::new(Cell::new(false));
    let mark = Mark(dropped.clone());
    driver.spawn_local(async move {
        let _mark = mark;
        std::future::pending::<()>().await
    });
    drop(driver);
    assert!(dropped.get());
    drop(guard);
}

#[test]
fn broker_one_shot_and_panic_responses() {
    let mut driver = setup();
    let handle = driver.handle().unwrap();
    register_service(&handle, "rust-handler-test").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let worker_calls = calls.clone();
    let _echo = driver
        .spawn(
            matcher("rust-handler-test.echo"),
            MessageRolemask::ALL,
            |req: &flux_core::request::BorrowedRequest<'_>| {
                Ok(req.decode()?.payload.unwrap_or_default().to_vec())
            },
            move |data| {
                let calls = worker_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Some(data))
                }
            },
        )
        .unwrap();
    let _panic = driver
        .spawn(
            matcher("rust-handler-test.panic"),
            MessageRolemask::ALL,
            |_| Ok(()),
            |_| -> std::future::Ready<flux_core::error::Result<Option<Vec<u8>>>> {
                panic!("constructor panic")
            },
        )
        .unwrap();
    let _async_panic = driver
        .spawn(
            matcher("rust-handler-test.asyncpanic"),
            MessageRolemask::ALL,
            |_| Ok(()),
            |_| async {
                panic!("future panic");
                #[allow(unreachable_code)]
                Ok(None)
            },
        )
        .unwrap();
    let completed = Rc::new(Cell::new(false));
    let complete = completed.clone();
    let token = driver.shutdown_token();
    let stop = StopOnDrop(token);
    driver.spawn_local(async move {
        let _stop = stop;
        let client = async {
            for (topic, payload, expected) in [
                ("rust-handler-test.echo", b"payload".as_slice(), None),
                ("rust-handler-test.panic", b"".as_slice(), Some(libc::EIO)),
                (
                    "rust-handler-test.asyncpanic",
                    b"".as_slice(),
                    Some(libc::EIO),
                ),
            ] {
                let rpc =
                    Rpc::create(&handle, topic, payload, RpcNodeId::Any, RpcFlags::NONE).unwrap();
                let rpc = AsyncRpc::new(rpc).unwrap().await;
                if let Some(errno) = expected {
                    assert_eq!(rpc.get_raw().unwrap_err().to_errno(), errno);
                } else {
                    assert_eq!(rpc.get_raw().unwrap(), Some(payload));
                }
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let rpc = Rpc::create(
                &handle,
                "rust-handler-test.echo",
                b"streaming",
                RpcNodeId::Any,
                RpcFlags::STREAMING,
            )
            .unwrap();
            let rpc = AsyncRpc::new(rpc).unwrap().await;
            assert_eq!(rpc.get_raw().unwrap_err().to_errno(), libc::EPROTO);
            assert_eq!(calls.load(Ordering::SeqCst), 1);

            let _noresponse = Rpc::create(
                &handle,
                "rust-handler-test.echo",
                b"noresponse",
                RpcNodeId::Any,
                RpcFlags::STREAMING | RpcFlags::NORESPONSE,
            )
            .unwrap();
            while calls.load(Ordering::SeqCst) != 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            complete.set(true);
        };
        tokio::time::timeout(Duration::from_secs(5), client)
            .await
            .unwrap();
    });
    driver.run().unwrap();
    assert!(completed.get());
}

#[test]
fn broker_stream_and_non_stream_rejection() {
    let mut driver = setup();
    let handle = driver.handle().unwrap();
    register_service(&handle, "rust-handler-stream-test").unwrap();
    let _handler = driver
        .spawn_stream(
            matcher("rust-handler-stream-test.data"),
            MessageRolemask::ALL,
            1,
            |_| Ok(()),
            |_, mut sender| async move {
                assert!(sender.send(Some(vec![1])).await);
                assert!(sender.send(Some(vec![2])).await);
                Ok(())
            },
        )
        .unwrap();
    let completed = Rc::new(Cell::new(false));
    let complete = completed.clone();
    let token = driver.shutdown_token();
    let stop = StopOnDrop(token);
    driver.spawn_local(async move {
        let _stop = stop;
        let client = async {
            let rpc = Rpc::create(
                &handle,
                "rust-handler-stream-test.data",
                &[],
                RpcNodeId::Any,
                RpcFlags::NONE,
            )
            .unwrap();
            let rpc = AsyncRpc::new(rpc).unwrap().await;
            assert_eq!(rpc.get_raw().unwrap_err().to_errno(), libc::EPROTO);
            let mut rpc = Rpc::create(
                &handle,
                "rust-handler-stream-test.data",
                &[],
                RpcNodeId::Any,
                RpcFlags::STREAMING,
            )
            .unwrap();
            for expected in [1, 2] {
                rpc = AsyncRpc::new(rpc).unwrap().await;
                assert_eq!(rpc.get_raw().unwrap(), Some(&[expected][..]));
                rpc.reset().unwrap();
            }
            rpc = AsyncRpc::new(rpc).unwrap().await;
            assert!(matches!(rpc.get_raw(), Err(FluxError::EndOfStreamRpc)));
            complete.set(true);
        };
        tokio::time::timeout(Duration::from_secs(5), client)
            .await
            .unwrap();
    });
    driver.run().unwrap();
    assert!(completed.get());
}

#[test]
fn dropping_handlers_cancels_pending_and_partial_replies() {
    let mut driver = setup();
    let handle = driver.handle().unwrap();
    register_service(&handle, "rust-handler-cancel-test").unwrap();
    let started = Arc::new(AtomicUsize::new(0));
    let worker_started = started.clone();
    let one_shot = driver
        .spawn(
            matcher("rust-handler-cancel-test.one"),
            MessageRolemask::ALL,
            |_| Ok(()),
            move |_| {
                let started = worker_started.clone();
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<flux_core::error::Result<Option<Vec<u8>>>>().await
                }
            },
        )
        .unwrap();
    let noresponse_started = Arc::new(AtomicUsize::new(0));
    let worker_started = noresponse_started.clone();
    let noresponse = driver
        .spawn(
            matcher("rust-handler-cancel-test.noresponse"),
            MessageRolemask::ALL,
            |_| Ok(()),
            move |_| {
                let started = worker_started.clone();
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<flux_core::error::Result<Option<Vec<u8>>>>().await
                }
            },
        )
        .unwrap();
    let stream = driver
        .spawn_stream(
            matcher("rust-handler-cancel-test.stream"),
            MessageRolemask::ALL,
            1,
            |_| Ok(()),
            |_, mut sender| async move {
                assert!(sender.send(Some(vec![42])).await);
                std::future::pending::<flux_core::error::Result<()>>().await
            },
        )
        .unwrap();
    let completed = Rc::new(Cell::new(false));
    let complete = completed.clone();
    let stop = StopOnDrop(driver.shutdown_token());
    driver.spawn_local(async move {
        let _stop = stop;
        tokio::time::timeout(Duration::from_secs(5), async {
            let one = Rpc::create(
                &handle,
                "rust-handler-cancel-test.one",
                &[],
                RpcNodeId::Any,
                RpcFlags::NONE,
            )
            .unwrap();
            while started.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            drop(one_shot);
            let one = AsyncRpc::new(one).unwrap().await;
            assert_eq!(one.get_raw().unwrap_err().to_errno(), libc::ECANCELED);

            let _rpc = Rpc::create(
                &handle,
                "rust-handler-cancel-test.noresponse",
                &[],
                RpcNodeId::Any,
                RpcFlags::NORESPONSE,
            )
            .unwrap();
            while noresponse_started.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            drop(noresponse);

            let rpc = Rpc::create(
                &handle,
                "rust-handler-cancel-test.stream",
                &[],
                RpcNodeId::Any,
                RpcFlags::STREAMING,
            )
            .unwrap();
            let mut rpc = AsyncRpc::new(rpc).unwrap().await;
            assert_eq!(rpc.get_raw().unwrap(), Some(&[42][..]));
            rpc.reset().unwrap();
            drop(stream);
            let rpc = AsyncRpc::new(rpc).unwrap().await;
            assert_eq!(rpc.get_raw().unwrap_err().to_errno(), libc::ECANCELED);
            complete.set(true);
        })
        .await
        .unwrap();
    });
    driver.run().unwrap();
    assert!(completed.get());
}

#[test]
fn retained_handler_rejects_requests_after_driver_shutdown() {
    let mut driver = setup();
    let handle = driver.handle().unwrap();
    register_service(&handle, "rust-handler-stopped-test").unwrap();
    let decoded = Rc::new(Cell::new(0));
    let decode_count = decoded.clone();
    let guard = driver
        .spawn(
            matcher("rust-handler-stopped-test.one"),
            MessageRolemask::ALL,
            move |_| {
                decode_count.set(decode_count.get() + 1);
                Ok(())
            },
            |_| async { Ok(None) },
        )
        .unwrap();
    driver.start().unwrap();
    driver.stop().unwrap();
    driver.wait().unwrap();

    let _noresponse = Rpc::create(
        &handle,
        "rust-handler-stopped-test.one",
        &[],
        RpcNodeId::Any,
        RpcFlags::NORESPONSE,
    )
    .unwrap();
    let mut rpc = Rpc::create(
        &handle,
        "rust-handler-stopped-test.one",
        &[],
        RpcNodeId::Any,
        RpcFlags::NONE,
    )
    .unwrap();
    let ready = Rc::new(Cell::new(false));
    let callback_ready = ready.clone();
    rpc.then(-1.0, move |_| callback_ready.set(true)).unwrap();
    let mut reactor = handle.get_reactor().unwrap().to_owned().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !ready.get() {
        assert!(std::time::Instant::now() < deadline, "RPC timed out");
        reactor.run(ReactorFlags::NOWAIT).unwrap();
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(rpc.get_raw().unwrap_err().to_errno(), libc::ECANCELED);
    assert_eq!(decoded.get(), 0);
    drop(guard);
}

fn setup_multi_thread() -> TokioDriver {
    // A single runtime worker makes it especially important that blocking work
    // is dispatched to the blocking pool rather than blocking the async worker.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let mut driver = TokioDriver::new(runtime);
    driver
        .initialize(FluxHandle::new_from_str_uri("", HandleFlags::NONE).unwrap())
        .unwrap();
    driver
}

#[test]
fn multi_thread_workers_overlap_off_reactor_thread() {
    let mut driver = setup_multi_thread();
    let handle = driver.handle().unwrap();
    register_service(&handle, "rust-handler-mt-test").unwrap();
    let owner = std::thread::current().id();
    let decoded = Rc::new(Cell::new(0));
    let decode_count = decoded.clone();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let _handler = driver
        .spawn(
            matcher("rust-handler-mt-test.echo"),
            MessageRolemask::ALL,
            move |req| {
                assert_eq!(std::thread::current().id(), owner);
                decode_count.set(decode_count.get() + 1);
                Ok(req.decode()?.payload.unwrap_or_default().to_vec())
            },
            move |data| {
                let barrier = barrier.clone();
                async move {
                    assert_ne!(std::thread::current().id(), owner);
                    tokio::time::timeout(Duration::from_secs(3), barrier.wait())
                        .await
                        .map_err(|_| {
                            FluxError::Io(std::io::Error::from_raw_os_error(libc::ETIMEDOUT))
                        })?;
                    Ok(Some(data))
                }
            },
        )
        .unwrap();
    let completed = Rc::new(Cell::new(false));
    let complete = completed.clone();
    let token = driver.shutdown_token();
    driver.spawn_local(async move {
        let _stop = StopOnDrop(token);
        tokio::time::timeout(Duration::from_secs(8), async {
            assert_eq!(std::thread::current().id(), owner);
            let first = Rpc::create(
                &handle,
                "rust-handler-mt-test.echo",
                b"first",
                RpcNodeId::Any,
                RpcFlags::NONE,
            )
            .unwrap();
            let second = Rpc::create(
                &handle,
                "rust-handler-mt-test.echo",
                b"second",
                RpcNodeId::Any,
                RpcFlags::NONE,
            )
            .unwrap();
            let (first, second) = tokio::join!(
                AsyncRpc::new(first).unwrap(),
                AsyncRpc::new(second).unwrap()
            );
            assert_eq!(std::thread::current().id(), owner);
            assert_eq!(first.get_raw().unwrap(), Some(b"first".as_slice()));
            assert_eq!(second.get_raw().unwrap(), Some(b"second".as_slice()));
            assert_eq!(decoded.get(), 2);
            complete.set(true);
        })
        .await
        .unwrap();
    });
    driver.run().unwrap();
    assert!(completed.get());
}

#[test]
fn multi_thread_blocking_workers_overlap_and_stream_terminates() {
    let mut driver = setup_multi_thread();
    let handle = driver.handle().unwrap();
    register_service(&handle, "rust-handler-blocking-test").unwrap();
    let owner = std::thread::current().id();
    let decoded = Rc::new(Cell::new(0));
    let decode_count = decoded.clone();
    let gate = Arc::new((std::sync::Mutex::new(0usize), std::sync::Condvar::new()));
    let _handler = driver
        .spawn_blocking(
            matcher("rust-handler-blocking-test.echo"),
            MessageRolemask::ALL,
            move |req| {
                assert_eq!(std::thread::current().id(), owner);
                decode_count.set(decode_count.get() + 1);
                Ok(req.decode()?.payload.unwrap_or_default().to_vec())
            },
            move |data| {
                assert_ne!(std::thread::current().id(), owner);
                let (lock, ready) = &*gate;
                let mut count = lock.lock().unwrap();
                *count += 1;
                ready.notify_all();
                let (count, timeout) = ready
                    .wait_timeout_while(count, Duration::from_secs(3), |count| *count < 2)
                    .unwrap();
                if timeout.timed_out() && *count < 2 {
                    return Err(FluxError::Io(std::io::Error::from_raw_os_error(
                        libc::ETIMEDOUT,
                    )));
                }
                Ok(Some(data))
            },
        )
        .unwrap();
    let _stream = driver
        .spawn_blocking_stream(
            matcher("rust-handler-blocking-test.stream"),
            MessageRolemask::ALL,
            1,
            move |_| {
                assert_eq!(std::thread::current().id(), owner);
                Ok(())
            },
            move |_, mut sender| {
                assert_ne!(std::thread::current().id(), owner);
                for value in 0..4 {
                    assert!(sender.blocking_send(Some(vec![value])));
                }
                Ok(())
            },
        )
        .unwrap();
    let completed = Rc::new(Cell::new(false));
    let complete = completed.clone();
    let token = driver.shutdown_token();
    driver.spawn_local(async move {
        let _stop = StopOnDrop(token);
        tokio::time::timeout(Duration::from_secs(8), async {
            assert_eq!(std::thread::current().id(), owner);
            let first = Rpc::create(
                &handle,
                "rust-handler-blocking-test.echo",
                b"first",
                RpcNodeId::Any,
                RpcFlags::NONE,
            )
            .unwrap();
            let second = Rpc::create(
                &handle,
                "rust-handler-blocking-test.echo",
                b"second",
                RpcNodeId::Any,
                RpcFlags::NONE,
            )
            .unwrap();
            let (first, second) = tokio::join!(
                AsyncRpc::new(first).unwrap(),
                AsyncRpc::new(second).unwrap()
            );
            assert_eq!(first.get_raw().unwrap(), Some(b"first".as_slice()));
            assert_eq!(second.get_raw().unwrap(), Some(b"second".as_slice()));
            assert_eq!(decoded.get(), 2);
            let mut stream = Rpc::create(
                &handle,
                "rust-handler-blocking-test.stream",
                &[],
                RpcNodeId::Any,
                RpcFlags::STREAMING,
            )
            .unwrap();
            for value in 0..4 {
                stream = AsyncRpc::new(stream).unwrap().await;
                assert_eq!(std::thread::current().id(), owner);
                assert_eq!(stream.get_raw().unwrap(), Some(&[value][..]));
                stream.reset().unwrap();
            }
            stream = AsyncRpc::new(stream).unwrap().await;
            assert!(matches!(stream.get_raw(), Err(FluxError::EndOfStreamRpc)));
            complete.set(true);
        })
        .await
        .unwrap();
    });
    driver.run().unwrap();
    assert!(completed.get());
}
