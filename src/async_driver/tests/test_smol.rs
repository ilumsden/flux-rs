use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use smol::LocalExecutor;

use crate::async_driver::smol::SmolDriver;
use crate::async_driver::{AsyncDriver, AsyncHandlerDriver, ShutdownToken};
use crate::error::FluxError;
use crate::handle::{FluxHandle, HandleFlags};
use crate::msg::{MessageMatch, MessageRolemask};

fn handle() -> FluxHandle {
    FluxHandle::new_from_str_uri("", HandleFlags::NONE).expect("open Flux handle")
}

fn driver() -> SmolDriver {
    SmolDriver::new(LocalExecutor::new())
}

#[test]
fn initialization_and_lifecycle() {
    let mut driver = driver();
    assert!(!driver.is_running());
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
    driver.wait().unwrap();
    driver.initialize(handle()).unwrap();
    let first = driver.handle().unwrap();
    assert!(matches!(
        driver.initialize(handle()),
        Err(FluxError::Logic(_))
    ));
    assert!(Rc::ptr_eq(&first, &driver.handle().unwrap()));
    driver.start().unwrap();
    assert!(driver.is_running());
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
    driver.stop().unwrap();
    driver.stop().unwrap();
    assert!(driver.is_running());
    driver.wait().unwrap();
    assert!(!driver.is_running());
    driver.wait().unwrap();
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
}

#[test]
fn local_task_is_awaited_on_the_calling_thread() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let ran = Rc::new(Cell::new(false));
    let ran_in_task = ran.clone();
    let token = driver.shutdown_token();
    let local_handle = driver.handle().unwrap();
    let thread = std::thread::current().id();
    let task = driver.spawn_local(async move {
        assert_eq!(thread, std::thread::current().id());
        assert!(local_handle.get_pollfd().is_ok());
        ran_in_task.set(true);
        token.cancel();
        42
    });
    driver.start().unwrap();
    assert!(!ran.get());
    driver.wait().unwrap();
    assert!(ran.get());
    assert_eq!(smol::future::block_on(task), 42);
    assert!(!driver.is_running());
}

#[test]
fn cancellation_wakes_driver_after_first_poll() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    driver.start().unwrap();
    driver.poll().unwrap();
    assert!(driver.is_running());
    driver.shutdown_token().cancel();
    driver.wait().unwrap();
    assert!(!driver.is_running());
}

#[test]
fn run_drives_executor() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let token = driver.shutdown_token();
    driver.spawn_local(async move { token.cancel() }).detach();
    driver.run().unwrap();
    assert!(!driver.is_running());
}

#[test]
fn invalid_sleep_durations_are_rejected_without_consuming_handle() {
    for duration in [Duration::ZERO, Duration::MAX] {
        let mut driver = SmolDriver::with_sleep_duration(LocalExecutor::new(), duration);
        driver.initialize(handle()).unwrap();
        assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
        assert!(driver.handle().is_some());
        assert!(!driver.is_running());
    }
}

#[test]
fn explicit_worker_and_sleep_duration_are_retained() {
    let worker = Arc::new(smol::Executor::new());
    let weak_worker = Arc::downgrade(&worker);
    let duration = Duration::from_secs(u64::MAX - 1);
    assert!(std::time::Instant::now().checked_add(duration).is_none());
    let mut driver =
        SmolDriver::with_worker_executor_and_sleep_duration(LocalExecutor::new(), worker, duration);
    assert!(weak_worker.upgrade().is_some());
    driver.initialize(handle()).unwrap();
    // This non-MAX duration passes the basic duration check, but cannot be
    // represented as a deadline. A default interval would start successfully.
    assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
    assert!(driver.handle().is_some());
    assert!(!driver.is_running());
    drop(driver);
    assert!(weak_worker.upgrade().is_none());
}

#[test]
fn worker_executor_rejects_invalid_sleep_durations_at_start() {
    for duration in [Duration::ZERO, Duration::MAX] {
        let worker = Arc::new(smol::Executor::new());
        let mut driver = SmolDriver::with_worker_executor_and_sleep_duration(
            LocalExecutor::new(),
            worker.clone(),
            duration,
        );
        driver.initialize(handle()).unwrap();
        assert!(matches!(driver.start(), Err(FluxError::Logic(_))));
        assert!(driver.handle().is_some());
        assert!(!driver.is_running());
        assert_eq!(Arc::strong_count(&worker), 2);
    }
}

#[test]
fn stopped_before_start_does_not_hang() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    driver.stop().unwrap();
    assert!(matches!(driver.run(), Err(FluxError::Logic(_))));
    assert!(!driver.is_running());
}

#[test]
fn dropping_driver_cleans_up_its_local_task() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let weak = Rc::downgrade(&driver.handle().unwrap());
    driver.start().unwrap();
    driver.poll().unwrap();
    drop(driver);
    assert!(weak.upgrade().is_none());
}

#[test]
fn wait_releases_driver_task_on_completion() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    driver.start().unwrap();
    driver.poll().unwrap();
    driver.stop().unwrap();
    driver.wait().unwrap();
    assert!(!driver.is_running());
}

#[test]
fn runnable_tasks_make_progress_without_idle_sleep() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let counter = Rc::new(Cell::new(0));
    let local_counter = counter.clone();
    let token = driver.shutdown_token();
    driver
        .spawn_local(async move {
            for _ in 0..128 {
                local_counter.set(local_counter.get() + 1);
                smol::future::yield_now().await;
            }
            token.cancel();
        })
        .detach();
    driver.run().unwrap();
    assert_eq!(counter.get(), 128);
}

#[test]
fn poll_error_cancels_and_releases_driver_task() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    driver.start().unwrap();
    driver.poll().unwrap();
    // An impossible descriptor cannot be reused concurrently by other tests.
    driver.fd = Some(i32::MAX);
    assert!(driver.poll().is_err());
    assert!(!driver.is_running());
    assert!(driver.shutdown_token().is_cancelled());
}

struct DropFlag(Rc<Cell<bool>>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

#[test]
fn wait_drops_pending_local_tasks_and_captured_handle() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    struct OwnerThreadDrop(Rc<Cell<bool>>, std::thread::ThreadId);
    impl Drop for OwnerThreadDrop {
        fn drop(&mut self) {
            assert_eq!(self.1, std::thread::current().id());
            self.0.set(true);
        }
    }
    let dropped = Rc::new(Cell::new(false));
    let guard = OwnerThreadDrop(dropped.clone(), std::thread::current().id());
    let local_handle = driver.handle().unwrap();
    let task = driver.spawn_local(async move {
        let _guard = guard;
        let _handle = local_handle;
        std::future::pending::<()>().await;
    });
    driver.start().unwrap();
    driver.poll().unwrap();
    driver.stop().unwrap();
    driver.wait().unwrap();
    assert!(dropped.get());
    assert!(smol::future::block_on(task.fallible()).is_none());
}

#[test]
fn drop_cancels_unpolled_and_pending_tasks_even_with_task_handles() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let weak = Rc::downgrade(&driver.handle().unwrap());
    let captured = driver.handle().unwrap();
    let unpolled = driver.spawn_local(async move { drop(captured) });
    let dropped = Rc::new(Cell::new(false));
    let guard = DropFlag(dropped.clone());
    let pending = driver.spawn_local(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });
    drop(driver);
    assert!(dropped.get());
    assert!(weak.upgrade().is_none());
    assert!(smol::future::block_on(unpolled.fallible()).is_none());
    assert!(smol::future::block_on(pending.fallible()).is_none());
}

#[test]
fn error_drops_pending_tasks() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let dropped = Rc::new(Cell::new(false));
    let guard = DropFlag(dropped.clone());
    let task = driver.spawn_local(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });
    driver.start().unwrap();
    driver.poll().unwrap();
    driver.fd = Some(i32::MAX);
    assert!(driver.wait().is_err());
    assert!(dropped.get());
    assert!(driver.shutdown_token().is_cancelled());
    assert!(!driver.is_running());
    assert!(smol::future::block_on(task.fallible()).is_none());
}

#[test]
fn tasks_queued_before_shutdown_are_cancelled_without_polling() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let ran = Rc::new(Cell::new(false));
    let dropped = Rc::new(Cell::new(false));
    let guard = DropFlag(dropped.clone());
    let flag = ran.clone();
    let task = driver.spawn_local(async move {
        let _guard = guard;
        flag.set(true);
    });
    driver.stop().unwrap();
    driver.wait().unwrap();
    assert!(!ran.get());
    assert!(dropped.get());
    assert!(smol::future::block_on(task.fallible()).is_none());
}

#[test]
fn drop_from_another_executor_task_releases_pending_flux_tasks() {
    let executor = LocalExecutor::new();
    let dropped = Rc::new(Cell::new(false));
    let inner_dropped = dropped.clone();
    let task = executor.spawn(async move {
        let mut driver = driver();
        driver.initialize(handle()).unwrap();
        let weak = Rc::downgrade(&driver.handle().unwrap());
        let handle = driver.handle().unwrap();
        let guard = DropFlag(inner_dropped);
        let pending = driver.spawn_local(async move {
            let _keep = (handle, guard);
            std::future::pending::<()>().await;
        });
        driver.start().unwrap();
        driver.poll().unwrap();
        drop(driver);
        assert!(weak.upgrade().is_none());
        assert!(smol::future::block_on(pending.fallible()).is_none());
    });
    smol::future::block_on(executor.run(task));
    assert!(dropped.get());
}

#[test]
fn local_tasks_submitted_after_shutdown_are_immediately_dropped() {
    let mut driver = driver();
    driver.stop().unwrap();
    let dropped = Rc::new(Cell::new(false));
    let guard = DropFlag(dropped.clone());
    let task = driver.spawn_local(async move { drop(guard) });
    assert!(dropped.get());
    assert!(smol::future::block_on(task.fallible()).is_none());
}

#[test]
fn blocking_handlers_are_rejected_without_running_callbacks() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut driver = driver();
    let decoded = Rc::new(Cell::new(false));
    let worked = Arc::new(AtomicBool::new(false));

    let decode_flag = decoded.clone();
    let work_flag = worked.clone();
    let result = driver.spawn_blocking(
        MessageMatch::new(None, None, Some("unused.oneshot")).unwrap(),
        MessageRolemask::ALL,
        move |_| {
            decode_flag.set(true);
            Ok(())
        },
        move |_| {
            work_flag.store(true, Ordering::SeqCst);
            Ok(None)
        },
    );
    assert!(
        matches!(result, Err(FluxError::Logic(ref message)) if message.contains("no blocking scheduler"))
    );

    let decode_flag = decoded.clone();
    let work_flag = worked.clone();
    let result = driver.spawn_blocking_stream(
        MessageMatch::new(None, None, Some("unused.stream")).unwrap(),
        MessageRolemask::ALL,
        1,
        move |_| {
            decode_flag.set(true);
            Ok(())
        },
        move |_, _| {
            work_flag.store(true, Ordering::SeqCst);
            Ok(())
        },
    );
    assert!(
        matches!(result, Err(FluxError::Logic(ref message)) if message.contains("no blocking scheduler"))
    );

    driver.stop().unwrap();
    driver.wait().unwrap();
    assert!(!decoded.get());
    assert!(!worked.load(Ordering::SeqCst));
}

#[test]
fn initialized_driver_rejects_blocking_handlers() {
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let matcher = || MessageMatch::new(None, None, Some("unused.*")).unwrap();
    assert!(matches!(
        driver.spawn_blocking(matcher(), MessageRolemask::ALL, |_| Ok(()), |_| Ok(None)),
        Err(FluxError::Logic(ref message)) if message.contains("no blocking scheduler")
    ));
    assert!(matches!(
        driver.spawn_blocking_stream(matcher(), MessageRolemask::ALL, 1, |_| Ok(()), |_, _| Ok(())),
        Err(FluxError::Logic(ref message)) if message.contains("no blocking scheduler")
    ));
}

// Isolate the snapshots from the test harness's other tests. A snapshot cannot
// detect a thread that both starts and exits between checkpoints.
#[cfg(target_os = "linux")]
#[test]
fn local_driver_does_not_add_live_threads() {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::time::Instant;

    use crate::rpc::{AsyncRpc, Rpc, RpcFlags, RpcNodeId};
    use crate::service::register_service;

    const CHILD: &str = "FLUX_SMOL_THREAD_TEST_CHILD";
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
                    "{}::local_driver_does_not_add_live_threads",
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
    let mut driver = driver();
    driver.initialize(handle()).unwrap();
    let handle = driver.handle().unwrap();
    let service = format!("smol-thread-test-{}", std::process::id());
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
    let response_baseline = baseline.clone();
    let task = driver.spawn_local(async move {
        let rpc = Rpc::create(&handle, &topic, &[], RpcNodeId::Any, RpcFlags::NONE).unwrap();
        let rpc = AsyncRpc::new(rpc).unwrap().await;
        assert_eq!(rpc.get_raw().unwrap(), Some(&[42][..]));
        assert_eq!(
            threads(),
            *response_baseline,
            "threads changed after response"
        );
        done.set(true);
    });
    driver.start().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !completed.get() && Instant::now() < deadline {
        driver.poll().unwrap();
        std::thread::sleep(Duration::from_micros(100));
    }
    assert!(completed.get(), "RPC task failed or timed out");
    assert!(smol::future::block_on(task.fallible()).is_some());
    driver.stop().unwrap();
    driver.wait().unwrap();
    assert_eq!(
        threads(),
        *baseline,
        "threads changed while driver was running"
    );
}
