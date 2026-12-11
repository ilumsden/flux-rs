use crate::async_driver::shutdown::shutdown_topic;

#[test]
fn shutdown_topic_is_an_exact_match() {
    assert_eq!(shutdown_topic("rust-test").unwrap(), "rust-test.shutdown");
    for name in ["", "*", "test?", "test[a]", "test\\foo"] {
        assert!(shutdown_topic(name).is_err(), "accepted {name:?}");
    }
}
