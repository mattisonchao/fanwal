use std::time::Duration;

use super::*;

#[compio::test]
async fn the_clock_moves_with_the_runtimes_time() {
    let before = now();
    compio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        now().duration_since(before) >= Duration::from_millis(5),
        "a sleep passes on this clock"
    );
}
