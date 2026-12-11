//! Tests for how `Plugin` owns the callbacks that C holds raw pointers to.
//!
//! Flux keeps a pointer to each registered callback for as long as the handler is registered,
//! and a plugin is often only seen through a borrowed wrapper that is dropped long before the
//! C plugin is destroyed. These tests exercise exactly those lifetimes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::flux_ptr_management::{AsFluxPtr, BorrowFluxPtrNoArgs, FromFluxPtrNoArgs, IntoFluxPtr};
use crate::plugin::{OwnedPlugin, OwnedPluginArgs, Plugin, PluginCallback, PluginHandler};

/// Increments a shared counter when dropped, to observe when a closure is freed.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn counting_callback(calls: &Arc<AtomicUsize>) -> PluginCallback {
    let calls = calls.clone();
    Box::new(move |_, _, _| {
        calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })
}

fn call(plugin: &Plugin, topic: &str) -> crate::error::Result<()> {
    let mut args = OwnedPluginArgs::new().unwrap();
    plugin.call(topic, &mut args)
}

#[test]
fn handler_runs_each_time_it_is_called() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler("test.topic", counting_callback(&calls))
        .unwrap();
    for expected in 1..=3 {
        call(&plugin, "test.topic").unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), expected);
    }
}

#[test]
fn handler_registered_through_a_borrowed_wrapper_outlives_that_wrapper() {
    // This is the situation in `flux_plugin_init`: the plugin is only seen through a borrowed
    // wrapper that is dropped as soon as init returns, while Flux keeps calling the handler.
    let calls = Arc::new(AtomicUsize::new(0));
    let owner = OwnedPlugin::new().unwrap();
    {
        let mut borrowed = unsafe { Plugin::borrow_ptr(owner.as_mut_ptr()) }.unwrap();
        borrowed
            .add_handler("test.topic", counting_callback(&calls))
            .unwrap();
        // `borrowed` is dropped here
    }
    call(&owner, "test.topic").unwrap();
    call(&owner, "test.topic").unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn handler_survives_the_owning_wrapper_being_converted_to_a_raw_pointer() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler("test.topic", counting_callback(&calls))
        .unwrap();
    let raw = plugin.into_raw();
    let rebuilt = unsafe { OwnedPlugin::from_ptr(raw) }.unwrap();
    call(&rebuilt, "test.topic").unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn handler_closure_is_freed_exactly_once_with_the_plugin() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "test.topic",
            Box::new(move |_, _, _| {
                let _keep = &guard;
                Ok(())
            }),
        )
        .unwrap();
    call(&plugin, "test.topic").unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(plugin);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn registering_a_topic_twice_is_rejected_and_keeps_the_first_handler() {
    let first = Arc::new(AtomicUsize::new(0));
    let second = Arc::new(AtomicUsize::new(0));
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler("test.topic", counting_callback(&first))
        .unwrap();
    assert!(
        plugin
            .add_handler("test.topic", counting_callback(&second))
            .is_err()
    );
    call(&plugin, "test.topic").unwrap();
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(second.load(Ordering::SeqCst), 0);
}

#[test]
fn removed_handler_is_no_longer_called() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler("test.topic", counting_callback(&calls))
        .unwrap();
    plugin.remove_handler("test.topic").unwrap();
    assert!(plugin.get_handler("test.topic").is_none());
    assert!(call(&plugin, "test.topic").is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn handler_can_remove_itself_while_running() {
    // The registration is torn down from inside the callback that is executing. The closure
    // must stay alive until it returns.
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let after_remove = Arc::new(AtomicUsize::new(0));
    let after_remove_in_cb = after_remove.clone();
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "test.topic",
            Box::new(move |mut plugin, _topic, _args| {
                plugin.remove_handler("test.topic")?;
                // The captured state must still be usable after the handler was removed
                let _keep = &guard;
                after_remove_in_cb.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        )
        .unwrap();
    call(&plugin, "test.topic").unwrap();
    assert_eq!(after_remove.load(Ordering::SeqCst), 1);
    assert!(plugin.get_handler("test.topic").is_none());
    drop(plugin);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn handler_calling_its_own_topic_is_refused_instead_of_aliasing_the_closure() {
    let depth = Arc::new(AtomicUsize::new(0));
    let max_depth = Arc::new(AtomicUsize::new(0));
    let (depth_in_cb, max_depth_in_cb) = (depth.clone(), max_depth.clone());
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "test.topic",
            Box::new(move |plugin, topic, _args| {
                let now = depth_in_cb.fetch_add(1, Ordering::SeqCst) + 1;
                max_depth_in_cb.fetch_max(now, Ordering::SeqCst);
                // Re-enter the same handler; this must fail rather than alias the closure
                let mut inner_args = OwnedPluginArgs::new().unwrap();
                let nested = plugin.call(topic, &mut inner_args);
                depth_in_cb.fetch_sub(1, Ordering::SeqCst);
                assert!(nested.is_err(), "nested call must be refused");
                Ok(())
            }),
        )
        .unwrap();
    call(&plugin, "test.topic").unwrap();
    assert_eq!(max_depth.load(Ordering::SeqCst), 1);
}

#[test]
fn match_handler_finds_the_registered_glob() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler("job.state.*", counting_callback(&calls))
        .unwrap();
    assert_eq!(
        plugin.match_handler("job.state.run").unwrap().pattern(),
        "job.state.*"
    );
    assert!(plugin.match_handler("other.topic").is_none());
}

#[test]
fn panic_in_handler_is_contained() {
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "test.topic",
            Box::new(|_, _, _| panic!("intentional panic in plugin handler")),
        )
        .unwrap();
    assert!(call(&plugin, "test.topic").is_err());
}

// =========================================================================
// get_handler / match_handler return a handle to the registered callback
// =========================================================================

#[test]
fn get_handler_returns_the_registered_handler() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler("test.topic", counting_callback(&calls))
        .unwrap();
    let handler = plugin.get_handler("test.topic").unwrap();
    assert_eq!(handler.pattern(), "test.topic");
    let mut args = OwnedPluginArgs::new().unwrap();
    handler.call(&plugin, "test.topic", &mut args).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn get_handler_requires_an_exact_topic_and_does_not_glob() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler("job.state.*", counting_callback(&calls))
        .unwrap();
    assert!(plugin.get_handler("job.state.run").is_none());
    assert!(plugin.get_handler("job.state.*").is_some());
}

#[test]
fn get_handler_on_a_plugin_without_handlers_is_none() {
    let plugin = OwnedPlugin::new().unwrap();
    assert!(plugin.get_handler("anything").is_none());
    assert!(plugin.match_handler("anything").is_none());
}

#[test]
fn match_handler_result_can_be_invoked_with_the_concrete_topic() {
    let received = Arc::new(parking_lot::Mutex::new(String::new()));
    let received_in_cb = received.clone();
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "job.state.*",
            Box::new(move |_, topic, _| {
                *received_in_cb.lock() = topic.to_string();
                Ok(())
            }),
        )
        .unwrap();
    let handler = plugin.match_handler("job.state.run").unwrap();
    let mut args = OwnedPluginArgs::new().unwrap();
    handler.call(&plugin, "job.state.run", &mut args).unwrap();
    assert_eq!(&*received.lock(), "job.state.run");
}

#[test]
fn returned_handler_keeps_the_callback_alive_after_the_handler_is_removed() {
    // A handle obtained from `get_handler` must never refer to freed memory, even after the
    // plugin forgets the handler.
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_in_cb = calls.clone();
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "test.topic",
            Box::new(move |_, _, _| {
                let _keep = &guard;
                calls_in_cb.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        )
        .unwrap();
    let handler: PluginHandler = plugin.get_handler("test.topic").unwrap();
    plugin.remove_handler("test.topic").unwrap();
    assert_eq!(
        drops.load(Ordering::SeqCst),
        0,
        "freed while still referenced"
    );

    let mut args = OwnedPluginArgs::new().unwrap();
    handler.call(&plugin, "test.topic", &mut args).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    drop(handler);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn returned_handler_keeps_the_callback_alive_after_the_plugin_is_destroyed() {
    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(drops.clone());
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "test.topic",
            Box::new(move |_, _, _| {
                let _keep = &guard;
                Ok(())
            }),
        )
        .unwrap();
    let handler = plugin.get_handler("test.topic").unwrap();
    drop(plugin);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(handler);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn invoking_a_handler_from_inside_itself_is_refused() {
    let nested_failed = Arc::new(AtomicUsize::new(0));
    let nested_failed_in_cb = nested_failed.clone();
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "test.topic",
            Box::new(move |plugin, topic, _args| {
                let handler = plugin.get_handler(topic).unwrap();
                let mut inner = OwnedPluginArgs::new().unwrap();
                if handler.call(&plugin, topic, &mut inner).is_err() {
                    nested_failed_in_cb.fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            }),
        )
        .unwrap();
    let handler = plugin.get_handler("test.topic").unwrap();
    let mut args = OwnedPluginArgs::new().unwrap();
    handler.call(&plugin, "test.topic", &mut args).unwrap();
    assert_eq!(nested_failed.load(Ordering::SeqCst), 1);
}

#[test]
fn panic_in_a_directly_invoked_handler_is_returned_as_an_error() {
    let mut plugin = OwnedPlugin::new().unwrap();
    plugin
        .add_handler(
            "test.topic",
            Box::new(|_, _, _| panic!("intentional panic")),
        )
        .unwrap();
    let handler = plugin.get_handler("test.topic").unwrap();
    let mut args = OwnedPluginArgs::new().unwrap();
    assert!(handler.call(&plugin, "test.topic", &mut args).is_err());
}

// =========================================================================
// remove_handler error reporting
// =========================================================================

#[test]
fn removing_a_topic_that_has_no_handler_succeeds_like_the_c_api() {
    // `flux_plugin_remove_handler` succeeds when there is nothing to remove
    let mut plugin = OwnedPlugin::new().unwrap();
    assert!(plugin.remove_handler("never.registered").is_ok());
}

#[test]
fn remove_handler_rejects_a_topic_that_cannot_be_passed_to_c() {
    // `flux_plugin_remove_handler` only fails for a NULL plugin/topic or an allocation failure
    // inside Flux, none of which the safe API can provoke. What can be checked is that a topic
    // with an interior NUL byte (which cannot be passed to C at all) is reported as an error.
    let mut plugin = OwnedPlugin::new().unwrap();
    assert!(plugin.remove_handler("bad\0topic").is_err());
}

#[test]
fn removing_the_same_topic_twice_succeeds() {
    // After the first removal neither Flux nor the Rust side knows the topic any more, and
    // the second removal must still be reported as the C call's (successful) result.
    let mut plugin = OwnedPlugin::new().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    plugin
        .add_handler("test.topic", counting_callback(&calls))
        .unwrap();
    plugin.remove_handler("test.topic").unwrap();
    // A second removal finds nothing in either place and must still succeed
    assert!(plugin.remove_handler("test.topic").is_ok());
}
#[test]
fn internal_aux_keys_are_reserved() {
    use crate::plugin::Plugin;

    let mut plugin = Plugin::new().unwrap();
    for key in ["flux.rust.jobtap_services", "flux.rust.plugin_handlers"] {
        assert!(plugin.set_aux(key, 1_u32).is_err());
        assert!(plugin.unset_aux(key).is_err());
        assert!(plugin.get_aux::<u32>(key).is_err());
        assert!(plugin.get_aux_raw(key).is_err());
    }
}
