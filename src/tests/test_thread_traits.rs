//! Compile-time checks for the thread-transfer policy of Flux wrappers.

use crate::future::{AsyncFluxFuture, BorrowedFluxFuture, OwnedFluxFuture};
use crate::handle::{BorrowedFluxHandle, OwnedFluxHandle};
use crate::hostlist::{BorrowedHostlist, OwnedHostlist};
use crate::idset::{BorrowedIdset, OwnedIdset};
use crate::job::{AsyncJobResult, AsyncJobStatus, JobResult, JobStatus};
use crate::kvs::kvs_dir::{BorrowedKvsDir, OwnedKvsDir};
use crate::kvs::txn::{BorrowedKvsTransaction, OwnedKvsTransaction};
use crate::kvs::{AsyncCommit, AsyncGetroot, AsyncLookup, Commit, Getroot, Lookup};
use crate::msg::{BorrowedMessage, OwnedMessage};
use crate::msg_handler::{BorrowedMsgHandler, OwnedMsgHandler};
use crate::plugin::{BorrowedPlugin, BorrowedPluginArgs, OwnedPlugin, OwnedPluginArgs};
use crate::reactor::{BorrowedReactor, FluxReactorThread, OwnedReactor};
use crate::request::{BorrowedRequest, OwnedRequest};
use crate::response::{BorrowedResponse, OwnedResponse};
use crate::rpc::{AsyncRpc, BorrowedRpc, OwnedRpc};

// The blanket impl always applies. If the tested trait also applies, there are
// two possible marker types and the inferred marker `_` becomes ambiguous.
macro_rules! assert_not_impl {
    ($ty:ty, $trait:path) => {
        const _: () = {
            trait AmbiguousIfImpl<A> {
                fn check() {}
            }
            impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
            struct Implemented;
            impl<T: ?Sized + $trait> AmbiguousIfImpl<Implemented> for T {}
            let _ = <$ty as AmbiguousIfImpl<_>>::check;
        };
    };
}

macro_rules! assert_not_send_sync {
    ($($ty:ty),+ $(,)?) => {
        $(
            assert_not_impl!($ty, Send);
            assert_not_impl!($ty, Sync);
        )+
    };
}

// 'static makes these negative assertions independent of a particular borrow's
// duration; it does not extend the lifetime of any borrowed object.
assert_not_send_sync!(
    OwnedFluxHandle,
    BorrowedFluxHandle<'static>,
    OwnedReactor,
    BorrowedReactor<'static>,
    OwnedFluxFuture,
    BorrowedFluxFuture<'static>,
    OwnedMessage,
    BorrowedMessage<'static>,
    OwnedRequest,
    BorrowedRequest<'static>,
    OwnedResponse,
    BorrowedResponse<'static>,
    OwnedMsgHandler,
    BorrowedMsgHandler<'static>,
    OwnedKvsDir,
    BorrowedKvsDir<'static>,
    OwnedPlugin,
    BorrowedPlugin<'static>,
    OwnedRpc<'static>,
    BorrowedRpc<'static, 'static>,
    AsyncFluxFuture,
    AsyncRpc<'static, crate::flux_ptr_management::Owned<flux_sys::core::flux_t>>,
    Lookup,
    Getroot,
    Commit,
    AsyncLookup,
    AsyncGetroot,
    AsyncCommit,
    JobStatus,
    JobResult,
    AsyncJobStatus,
    AsyncJobResult,
    crate::async_driver::AsyncHandler,
);

#[cfg(feature = "tokio")]
assert_not_send_sync!(crate::async_driver::TokioDriver);

#[cfg(feature = "smol")]
assert_not_send_sync!(crate::async_driver::SmolDriver);

#[cfg(feature = "jobtap")]
assert_not_send_sync!(
    crate::jobtap::OwnedJobtapPlugin,
    crate::jobtap::BorrowedJobtapPlugin<'static>,
);

assert_not_impl!(FluxReactorThread, Sync);
assert_not_impl!(OwnedIdset, Sync);
assert_not_impl!(BorrowedIdset<'static>, Sync);
assert_not_impl!(OwnedHostlist, Sync);
assert_not_impl!(BorrowedHostlist<'static>, Sync);
assert_not_impl!(OwnedKvsTransaction, Sync);
assert_not_impl!(BorrowedKvsTransaction<'static>, Sync);
assert_not_impl!(OwnedPluginArgs, Sync);
assert_not_impl!(BorrowedPluginArgs<'static>, Sync);

#[test]
fn thread_transfer_traits() {
    fn assert_send<T: Send>() {}
    fn assert_borrowed_send<'a>(_: &'a ()) {
        assert_send::<BorrowedIdset<'a>>();
        assert_send::<BorrowedHostlist<'a>>();
        assert_send::<BorrowedKvsTransaction<'a>>();
        assert_send::<BorrowedPluginArgs<'a>>();
    }

    assert_send::<OwnedIdset>();
    assert_send::<OwnedHostlist>();
    assert_send::<OwnedKvsTransaction>();
    assert_send::<OwnedPluginArgs>();
    assert_send::<FluxReactorThread>();
    assert_borrowed_send(&());
}

#[test]
fn owned_send_wrappers_support_sequential_thread_handoff() {
    use crate::hostlist::Hostlist;
    use crate::idset::{Idset, IdsetFlags};
    use crate::kvs::{KvsFlags, KvsTransaction};
    use crate::plugin::{PluginArgUpdateDirection, PluginArgs};

    let mut ids = Idset::new(0, IdsetFlags::AUTOGROW).unwrap();
    ids.insert(1).unwrap();
    let mut hosts = Hostlist::new().unwrap();
    hosts.push("node1").unwrap();
    let mut txn = KvsTransaction::new().unwrap();
    txn.put("first", b"one", KvsFlags::NONE).unwrap();
    let mut args = PluginArgs::new().unwrap();
    args.insert_input("first", 1_u32, false).unwrap();
    args.update(PluginArgUpdateDirection::PushToC).unwrap();

    let (ids, mut hosts, txn, mut args) = std::thread::spawn(move || {
        assert!(ids.contains(1));
        ids.insert(2).unwrap();
        assert_eq!(hosts.nth(0).as_deref(), Some("node1"));
        hosts.push("node2").unwrap();
        txn.put("second", b"two", KvsFlags::NONE).unwrap();
        args.update(PluginArgUpdateDirection::PullFromC).unwrap();
        assert_eq!(args.get_input::<u32>("first"), Some(1));
        args.insert_output("second", 2_u32, false).unwrap();
        args.update(PluginArgUpdateDirection::PushToC).unwrap();
        (ids, hosts, txn, args)
    })
    .join()
    .unwrap();

    assert!(ids.contains(2));
    assert_eq!(hosts.nth(1).as_deref(), Some("node2"));
    args.update(PluginArgUpdateDirection::PullFromC).unwrap();
    assert_eq!(args.get_output::<u32>("second"), Some(2));
    drop(txn);
}
