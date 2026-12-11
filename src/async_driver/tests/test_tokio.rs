use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use crate::async_driver::AsyncDriver;
#[cfg(target_os = "linux")]
use crate::async_driver::AsyncHandlerDriver;
use crate::async_driver::tokio::TokioDriver;
use crate::error::FluxError;
use crate::handle::{FluxHandle, HandleFlags};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn handle() -> FluxHandle {
    FluxHandle::new_from_str_uri("", HandleFlags::NONE).expect("open Flux handle")
}

#[test]
fn start_requires_initialization_and_wait_without_start_is_noop() {
    let mut driver = TokioDriver::new(runtime());
    assert_eq!(
        driver.runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread
    );
    assert!(!driver.is_running());
    assert!(driver.handle().is_none());
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
    driver.wait().unwrap();
}

#[test]
fn initialize_is_single_use() {
    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    let original = driver.handle().unwrap();
    assert!(matches!(
        driver.initialize(handle()),
        Err(FluxError::Logic(_))
    ));
    assert!(Rc::ptr_eq(&original, &driver.handle().unwrap()));
}

#[test]
fn start_is_queued_until_wait_and_stop_joins() {
    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    let ran = Rc::new(Cell::new(false));
    let local_ran = ran.clone();
    let token = driver.shutdown_token();
    let local_handle = driver.handle().unwrap();
    let thread = std::thread::current().id();
    driver.spawn_local(async move {
        assert_eq!(thread, std::thread::current().id());
        // Registration futures can retain the thread-affine handle locally.
        assert!(local_handle.get_pollfd().is_ok());
        local_ran.set(true);
        token.cancel();
    });
    driver.start().unwrap();
    assert!(driver.is_running());
    assert!(!ran.get());
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
    driver.wait().unwrap();
    assert!(ran.get());
    assert!(!driver.is_running());
    driver.wait().unwrap();
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
}

#[test]
fn stop_before_driver_is_polled_exits_without_opening_pollfd() {
    struct OnDrop(Rc<Cell<bool>>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    let ran = Rc::new(Cell::new(false));
    let dropped = Rc::new(Cell::new(false));
    let ran_in_task = ran.clone();
    let guard = OnDrop(dropped.clone());
    let task = driver.spawn_local(async move {
        let _guard = guard;
        ran_in_task.set(true);
    });
    driver.start().unwrap();
    driver.stop().unwrap();
    driver.stop().unwrap();
    assert!(driver.is_running());
    driver.wait().unwrap();
    assert!(!driver.is_running());
    assert!(!ran.get());
    assert!(dropped.get());
    assert!(task.is_finished());
    assert!(runtime().block_on(task).unwrap_err().is_cancelled());
}

#[test]
fn run_drives_local_futures() {
    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    let token = driver.shutdown_token();
    driver.spawn_local(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        token.cancel();
    });
    driver.run().unwrap();
    assert!(!driver.is_running());
}

#[test]
fn invalid_sleep_durations_are_rejected() {
    for duration in [Duration::ZERO, Duration::MAX] {
        let mut driver = TokioDriver::with_sleep_duration(runtime(), duration);
        driver.initialize(handle()).unwrap();
        assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
        assert!(!driver.is_running());
    }
}

#[test]
fn nested_runtime_wait_returns_error_and_preserves_task() {
    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    driver.start().unwrap();
    let outer = runtime();
    outer.block_on(async {
        assert!(matches!(driver.wait(), Err(FluxError::Logic(_))));
        assert!(driver.is_running());
    });
    driver.stop().unwrap();
    driver.wait().unwrap();
    assert!(!driver.is_running());
}

#[test]
fn cancellation_before_start_is_terminal() {
    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    driver.stop().unwrap();
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
    assert!(!driver.is_running());
}

#[test]
fn shutdown_token_wakes_driver_from_another_thread() {
    let mut driver = TokioDriver::with_sleep_duration(runtime(), Duration::from_secs(60));
    driver.initialize(handle()).unwrap();
    let token = driver.shutdown_token();
    let thread = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        token.cancel();
    });
    driver.run().unwrap();
    thread.join().unwrap();
    assert!(!driver.is_running());
}

#[test]
fn dropping_driver_drops_unpolled_local_future() {
    struct OnDrop(Rc<Cell<bool>>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    let dropped = Rc::new(Cell::new(false));
    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    let guard = OnDrop(dropped.clone());
    driver.spawn_local(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });
    driver.start().unwrap();
    drop(driver);
    assert!(dropped.get());
}

#[test]
fn wait_cancels_pending_local_callbacks_on_owner_thread() {
    struct OnDrop(Rc<Cell<bool>>, std::thread::ThreadId);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            assert_eq!(self.1, std::thread::current().id());
            self.0.set(true);
        }
    }

    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    let handle = driver.handle().unwrap();
    let dropped = Rc::new(Cell::new(false));
    let started = Rc::new(Cell::new(false));
    let guard = OnDrop(dropped.clone(), std::thread::current().id());
    let started_local = started.clone();
    let callback = driver.spawn_local(async move {
        let _guard = guard;
        let _handle = handle;
        started_local.set(true);
        std::future::pending::<()>().await;
    });
    let token = driver.shutdown_token();
    driver.spawn_local(async move {
        tokio::task::yield_now().await;
        token.cancel();
    });
    driver.run().unwrap();
    assert!(started.get());
    assert!(dropped.get());
    assert!(callback.is_finished());
    assert_eq!(Rc::strong_count(&driver.handle().unwrap()), 2);
}

#[test]
fn stop_before_start_disposes_queued_work_on_wait() {
    struct OnDrop(Rc<Cell<bool>>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let mut driver = TokioDriver::new(runtime());
    let dropped = Rc::new(Cell::new(false));
    let guard = OnDrop(dropped.clone());
    let task = driver.spawn_local(async move { drop(guard) });
    driver.stop().unwrap();
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
    driver.wait().unwrap();
    assert!(dropped.get());
    assert!(task.is_finished());

    let guard = OnDrop(Rc::new(Cell::new(false)));
    let task = driver.spawn_local(async move { drop(guard) });
    assert!(task.is_finished());
}

#[test]
fn owned_runtime_can_be_dropped_inside_another_runtime() {
    let outer = runtime();
    outer.block_on(async {
        let mut driver = TokioDriver::new(runtime());
        driver.initialize(handle()).unwrap();
        driver.start().unwrap();
        drop(driver);
    });
}

// Isolate the thread snapshots from other concurrently running tests. This
// detects added threads alive at the checkpoints, not short-lived threads that
// start and exit between them.
#[cfg(target_os = "linux")]
#[test]
fn current_thread_driver_does_not_add_live_threads() {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use crate::msg::{MessageMatch, MessageRolemask};
    use crate::rpc::{AsyncRpc, Rpc, RpcFlags, RpcNodeId};
    use crate::service::register_service;

    const CHILD: &str = "FLUX_TOKIO_THREAD_TEST_CHILD";
    fn threads() -> BTreeSet<u32> {
        std::fs::read_dir("/proc/self/task")
            .unwrap()
            .map(|entry| {
                entry
                    .unwrap()
                    .file_name()
                    .to_str()
                    .unwrap()
                    .parse()
                    .unwrap()
            })
            .collect()
    }
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                &format!(
                    "{}::current_thread_driver_does_not_add_live_threads",
                    module_path!().split_once("::").unwrap().1
                ),
                "--exact",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "child did not run the test: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }

    let baseline = Arc::new(threads());
    let mut driver = TokioDriver::new(runtime());
    driver.initialize(handle()).unwrap();
    let handle = driver.handle().unwrap();
    let service = format!("tokio-thread-test-{}", std::process::id());
    let topic = format!("{service}.echo");
    register_service(&handle, &service).unwrap();
    let worker_baseline = baseline.clone();
    let _handler = driver
        .spawn(
            MessageMatch::new(None, None, Some(&topic)).unwrap(),
            MessageRolemask::ALL,
            |_| Ok(()),
            move |_| {
                let baseline = worker_baseline.clone();
                async move {
                    assert_eq!(threads(), *baseline, "threads changed in worker");
                    Ok(Some(vec![42]))
                }
            },
        )
        .unwrap();
    assert_eq!(threads(), *baseline, "threads changed during setup");

    let completed = Rc::new(Cell::new(false));
    let done = completed.clone();
    let token = driver.shutdown_token();
    let response_baseline = baseline.clone();
    driver.spawn_local(async move {
        struct Stop(crate::async_driver::TokioShutdownToken);
        impl Drop for Stop {
            fn drop(&mut self) {
                self.0.cancel();
            }
        }
        let _stop = Stop(token);
        let rpc = Rpc::create(&handle, &topic, &[], RpcNodeId::Any, RpcFlags::NONE).unwrap();
        let rpc = tokio::time::timeout(Duration::from_secs(5), AsyncRpc::new(rpc).unwrap())
            .await
            .expect("RPC timed out");
        assert_eq!(rpc.get_raw().unwrap(), Some(&[42][..]));
        assert_eq!(
            threads(),
            *response_baseline,
            "threads changed after response"
        );
        done.set(true);
    });
    driver.run().unwrap();
    assert!(completed.get(), "RPC task failed");
    assert_eq!(
        threads(),
        *baseline,
        "threads changed while driver was running"
    );
}
