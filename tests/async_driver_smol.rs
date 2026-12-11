#![cfg(feature = "smol")]

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use flux_core::async_driver::{AsyncDriver, AsyncHandlerDriver, ShutdownToken, SmolDriver};
use flux_core::error::FluxError;
use flux_core::handle::{FluxHandle, HandleFlags};
use flux_core::msg::{MessageMatch, MessageRolemask};
use smol::LocalExecutor;

fn handle() -> FluxHandle {
    FluxHandle::new_from_str_uri("", HandleFlags::NONE).expect("open Flux handle")
}

fn driver() -> SmolDriver {
    SmolDriver::new(LocalExecutor::new())
}

#[test]
fn handler_workers_use_selected_executor() {
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    use flux_core::rpc::{AsyncRpc, Rpc, RpcFlags, RpcNodeId};
    use flux_core::service::register_service;

    for use_worker in [false, true] {
        let worker = Arc::new(smol::Executor::new());
        let mut driver = if use_worker {
            SmolDriver::with_worker_executor_and_sleep_duration(
                LocalExecutor::new(),
                worker.clone(),
                Duration::from_millis(17),
            )
        } else {
            driver()
        };
        driver.initialize(handle()).unwrap();
        if use_worker {
            let matcher = || MessageMatch::new(None, None, Some("unused.*")).unwrap();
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
        let handle = driver.handle().unwrap();
        let service = if use_worker {
            "smol-worker-test"
        } else {
            "smol-local-test"
        };
        register_service(&handle, service).unwrap();
        let thread_ids = Arc::new(Mutex::new(Vec::new()));
        let one_ids = thread_ids.clone();
        let one_topic = format!("{service}.one");
        let _one = driver
            .spawn(
                MessageMatch::new(None, None, Some(&one_topic)).unwrap(),
                MessageRolemask::ALL,
                |_| Ok(()),
                move |_| {
                    let ids = one_ids.clone();
                    async move {
                        ids.lock().unwrap().push(std::thread::current().id());
                        Ok(Some(vec![7]))
                    }
                },
            )
            .unwrap();
        let stream_ids = thread_ids.clone();
        let stream_topic = format!("{service}.stream");
        let _stream = driver
            .spawn_stream(
                MessageMatch::new(None, None, Some(&stream_topic)).unwrap(),
                MessageRolemask::ALL,
                1,
                |_| Ok(()),
                move |_, mut sender| {
                    let ids = stream_ids.clone();
                    async move {
                        ids.lock().unwrap().push(std::thread::current().id());
                        assert!(sender.send(Some(vec![1])).await);
                        assert!(sender.send(Some(vec![2])).await);
                        Ok(())
                    }
                },
            )
            .unwrap();
        // The test, not the driver, creates and drives the worker thread.
        let stop = flux_core::async_driver::SmolShutdownToken::new();
        let runner = if use_worker {
            let executor = worker.clone();
            let stop = stop.clone();
            Some(std::thread::spawn(move || {
                smol::future::block_on(executor.run(stop.cancelled()));
            }))
        } else {
            None
        };
        let worker_id = runner.as_ref().map(|runner| runner.thread().id());
        let completed = Rc::new(Cell::new(false));
        let done = completed.clone();
        let task = driver.spawn_local(async move {
            let rpc =
                Rpc::create(&handle, &one_topic, &[], RpcNodeId::Any, RpcFlags::NONE).unwrap();
            let rpc = AsyncRpc::new(rpc).unwrap().await;
            assert_eq!(rpc.get_raw().unwrap(), Some(&[7][..]));
            let mut rpc = Rpc::create(
                &handle,
                &stream_topic,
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
            done.set(true);
        });
        driver.start().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !completed.get() && Instant::now() < deadline {
            driver.poll().unwrap();
            std::thread::sleep(Duration::from_micros(100));
        }
        driver.stop().unwrap();
        driver.wait().unwrap();
        stop.cancel();
        if let Some(runner) = runner {
            runner.join().unwrap();
        }
        assert!(completed.get(), "handler RPCs timed out");
        assert!(smol::future::block_on(task.fallible()).is_some());
        let ids = thread_ids.lock().unwrap();
        assert_eq!(ids.len(), 2);
        let expected = worker_id.unwrap_or_else(|| std::thread::current().id());
        assert!(ids.iter().all(|id| *id == expected));
        drop(ids);
        drop(driver);
        assert_eq!(
            Arc::strong_count(&worker),
            1,
            "handler guards retain worker executor"
        );
    }
}

#[test]
fn external_worker_observes_driver_shutdown() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    use flux_core::rpc::{Rpc, RpcFlags, RpcNodeId};
    use flux_core::service::register_service;

    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let worker = Arc::new(smol::Executor::new());
    let mut driver = SmolDriver::with_worker_executor(LocalExecutor::new(), worker.clone());
    driver.initialize(handle()).unwrap();
    let handle = driver.handle().unwrap();
    register_service(&handle, "smol-cancel-test").unwrap();
    let started = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let worker_started = started.clone();
    let worker_dropped = dropped.clone();
    let _handler = driver
        .spawn(
            MessageMatch::new(None, None, Some("smol-cancel-test.wait")).unwrap(),
            MessageRolemask::ALL,
            |_| Ok(()),
            move |_| {
                let started = worker_started.clone();
                let dropped = Dropped(worker_dropped.clone());
                async move {
                    let _dropped = dropped;
                    started.store(true, Ordering::SeqCst);
                    std::future::pending::<flux_core::error::Result<Option<Vec<u8>>>>().await
                }
            },
        )
        .unwrap();
    let stop = flux_core::async_driver::SmolShutdownToken::new();
    let worker_stop = stop.clone();
    let executor = worker.clone();
    let runner =
        std::thread::spawn(move || smol::future::block_on(executor.run(worker_stop.cancelled())));
    let _rpc = Rpc::create(
        &handle,
        "smol-cancel-test.wait",
        &[],
        RpcNodeId::Any,
        RpcFlags::NONE,
    )
    .unwrap();
    driver.start().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !started.load(Ordering::SeqCst) && Instant::now() < deadline {
        driver.poll().unwrap();
        std::thread::sleep(Duration::from_micros(100));
    }
    driver.stop().unwrap();
    driver.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !dropped.load(Ordering::SeqCst) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_micros(100));
    }
    stop.cancel();
    runner.join().unwrap();
    assert!(started.load(Ordering::SeqCst), "worker never started");
    assert!(
        dropped.load(Ordering::SeqCst),
        "worker did not observe shutdown"
    );
}
