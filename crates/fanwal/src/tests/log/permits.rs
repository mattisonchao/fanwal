use super::*;

#[test]
fn new_permits_are_all_free() {
    let permits = Permits::new(1 << 20);
    assert_eq!((permits.memory_limit(), permits.used()), (1 << 20, 0));
    assert_eq!(
        format!("{permits:?}"),
        "Permits { memory_limit: 1048576, used: 0 }"
    );
}

#[test]
fn clones_count_against_one_limit() {
    let permits = Permits::new(1 << 20);
    let clone = permits.clone();
    let buffer = crate::Buffer::new(&clone).expect("room for two chunks");
    assert_eq!(permits.used(), 512 << 10, "taken through the clone");
    drop(buffer);
    assert_eq!(permits.used(), 0);
}

#[test]
fn permits_are_send_and_sync() {
    fn shared_across_threads<T: Send + Sync>(_: &T) {}
    shared_across_threads(&Permits::new(1));
}
