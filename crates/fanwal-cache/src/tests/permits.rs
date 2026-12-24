use super::*;

#[test]
fn new_permits_are_all_free() {
    let permits = Permits::new(100);
    assert_eq!(
        (permits.limit(), permits.used(), permits.free()),
        (100, 0, 100)
    );
    assert_eq!(format!("{permits:?}"), "Permits { limit: 100, used: 0 }");
}

#[test]
fn take_exact_takes_all_or_nothing() {
    let permits = Permits::new(100);
    assert!(permits.take_exact(60));
    assert!(!permits.take_exact(41), "only 40 are free");
    assert!(permits.take_exact(40));
    assert_eq!(permits.free(), 0);
    assert!(permits.take_exact(0), "nothing is always there");
}

#[test]
fn take_takes_up_to_what_is_free() {
    let permits = Permits::new(100);
    assert_eq!(permits.take(10, 30), Some(30));
    assert_eq!(permits.take(10, 100), Some(70), "what was left");
    assert_eq!(permits.take(1, 1), None);
    permits.give(25);
    assert_eq!(permits.take(30, 40), None, "fewer than the least it needs");
    assert_eq!(permits.take(20, 10), Some(20), "never less than the least");
    assert_eq!(permits.used(), 95);
}

#[test]
fn clones_share_one_counter_across_threads() {
    let permits = Permits::new(1000);
    let other = permits.clone();
    #[allow(clippy::disallowed_methods, reason = "Permits are what threads share")]
    let thread = std::thread::spawn(move || {
        for _ in 0..100 {
            assert!(other.take_exact(5));
        }
    });
    for _ in 0..100 {
        assert!(permits.take_exact(5));
    }
    thread.join().unwrap();
    assert_eq!(permits.free(), 0, "every take counted once");
    permits.give(0);
    assert_eq!(permits.free(), 0);
}
