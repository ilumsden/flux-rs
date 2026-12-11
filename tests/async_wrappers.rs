#![cfg(feature = "tokio")]

use std::cell::Cell;
use std::process::{Command, Stdio};
use std::rc::Rc;
use std::time::Duration;

use flux_core::async_driver::{AsyncDriver, TokioDriver, TokioShutdownToken};
use flux_core::future::AsyncFluxFuture;
use flux_core::handle::{FluxHandle, HandleFlags};
use flux_core::job::jobspec::JobspecV1;
use flux_core::job::{
    AsyncJobResult, AsyncJobStatus, Job, JobId, JobResultCode, JobSubmitFlags, submit_async,
};
use flux_core::kvs::{AsyncCommit, AsyncGetroot, AsyncLookup, Kvs, KvsFlags, KvsTransaction};

// Flux's KVS_PRIMARY_NAMESPACE is "primary". Never inherit FLUX_KVS_NAMESPACE.
const NAMESPACE: &str = "primary";

fn unique_key() -> String {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // CLOCK_MONOTONIC plus PID avoids collisions between runs, including PID reuse.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut time) },
        0
    );
    format!(
        "async_wrappers_{}_{}_{}",
        std::process::id(),
        time.tv_sec,
        time.tv_nsec
    )
}

// Use a separate connection and a bounded subprocess: cleanup must also run
// when an assertion panics or the local task times out and stops the driver.
struct CleanupKey(String);

impl Drop for CleanupKey {
    fn drop(&mut self) {
        let result = Command::new("timeout")
            .args([
                "5s", "flux", "kvs", "unlink", "-N", NAMESPACE, "-f", &self.0,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        if !matches!(result, Ok(status) if status.success()) {
            eprintln!("best-effort cleanup failed for KVS key {}", self.0);
        }
    }
}

struct StopOnDrop(TokioShutdownToken);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn setup() -> TokioDriver {
    let runtime = tokio::runtime::Builder::new_current_thread()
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
fn kvs_wrappers_return_broker_values_on_owner_thread() {
    let mut driver = setup();
    let handle = driver.handle().unwrap();
    let key = unique_key();
    let _cleanup = CleanupKey(key.clone());
    let owner = std::thread::current().id();
    let completed = Rc::new(Cell::new(false));
    let complete = completed.clone();
    let stop = StopOnDrop(driver.shutdown_token());
    driver.spawn_local(async move {
        let _stop = stop;
        tokio::time::timeout(Duration::from_secs(15), async {
            assert_eq!(std::thread::current().id(), owner);
            let kvs = Kvs::new(&handle);
            let value = b"real broker value";
            let mut txn = KvsTransaction::new().unwrap();
            txn.put(&key, value, KvsFlags::NONE).unwrap();
            let commit =
                AsyncCommit::new(kvs.commit(&txn, KvsFlags::NONE, Some(NAMESPACE)).unwrap())
                    .unwrap()
                    .await;
            assert_eq!(std::thread::current().id(), owner);
            let sequence = commit.get_sequence().unwrap();
            assert!(sequence > 0);

            let lookup =
                AsyncLookup::new(kvs.lookup(&key, KvsFlags::NONE, Some(NAMESPACE)).unwrap())
                    .unwrap()
                    .await;
            assert_eq!(std::thread::current().id(), owner);
            assert_eq!(lookup.get_key().unwrap(), Some(key.as_str()));
            assert_eq!(lookup.get().unwrap(), value);

            let root = AsyncGetroot::new(kvs.getroot(Some(NAMESPACE)).unwrap())
                .unwrap()
                .await;
            assert_eq!(std::thread::current().id(), owner);
            assert!(root.get_sequence().unwrap() >= sequence);
            assert_eq!(
                root.get_owner().unwrap(),
                handle
                    .get_attr("security.owner")
                    .unwrap()
                    .parse::<u32>()
                    .unwrap()
            );

            let mut txn = KvsTransaction::new().unwrap();
            txn.unlink(&key, KvsFlags::NONE).unwrap();
            AsyncCommit::new(kvs.commit(&txn, KvsFlags::NONE, Some(NAMESPACE)).unwrap())
                .unwrap()
                .await
                .get_sequence()
                .unwrap();
            let missing =
                AsyncLookup::new(kvs.lookup(&key, KvsFlags::NONE, Some(NAMESPACE)).unwrap())
                    .unwrap()
                    .await;
            assert_eq!(missing.get().unwrap_err().to_errno(), libc::ENOENT);
            complete.set(true);
        })
        .await
        .expect("KVS wrapper test timed out");
    });
    driver.run().unwrap();
    assert!(completed.get());
}

#[test]
fn job_wrappers_return_real_job_status_and_result_on_owner_thread() {
    let mut driver = setup();
    let handle = driver.handle().unwrap();
    let owner = std::thread::current().id();
    let completed = Rc::new(Cell::new(false));
    let complete = completed.clone();
    let stop = StopOnDrop(driver.shutdown_token());
    driver.spawn_local(async move {
        let _stop = stop;
        tokio::time::timeout(Duration::from_secs(30), async {
            assert_eq!(std::thread::current().id(), owner);
            let jobspec = JobspecV1::per_resource(["true"])
                .ncores(1)
                .build_jobspec()
                .unwrap();
            let submitted =
                submit_async(&handle, &jobspec, None, Some(JobSubmitFlags::WAITABLE)).unwrap();
            let id = JobId::try_from(AsyncFluxFuture::new(submitted).unwrap().await).unwrap();
            let job = Job::new(&handle, id).unwrap();
            let status = AsyncJobStatus::new(job.wait().unwrap()).unwrap();
            let result = AsyncJobResult::new(job.result().unwrap()).unwrap();
            let (mut status, result) = tokio::join!(status, result);
            assert_eq!(std::thread::current().id(), owner);
            assert_eq!(status.get_id().unwrap(), id);
            assert!(status.get_success().unwrap());
            assert_eq!(status.get_errstr().unwrap(), "");
            let info = result.get_info_json().unwrap();
            assert_eq!(info["id"].as_u64(), Some(*id));
            assert_eq!(
                info["result"].as_u64(),
                Some(JobResultCode::COMPLETED.bits() as u64)
            );
            complete.set(true);
        })
        .await
        .expect("job wrapper test timed out");
    });
    driver.run().unwrap();
    assert!(completed.get());
}
