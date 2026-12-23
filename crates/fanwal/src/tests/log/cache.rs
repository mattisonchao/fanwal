use std::rc::Rc;

use fanwal_cache::ChunkKey;

use super::*;
use crate::Log;
use crate::testing::{CHUNK, append_all, builder, read_all, shared, temp_dir};

/// The memory `log`'s own chunks take in its cache.
fn used(log: &Log) -> usize {
    shared(log).cache.borrow().used()
}

#[test]
fn a_new_cache_is_empty() {
    let cache = Cache::new(1 << 20);
    assert_eq!(cache.memory_limit(), 1 << 20);
    assert_eq!(cache.used(), 0);
    assert_eq!(
        format!("{cache:?}"),
        "Cache { memory_limit: 1048576, used: 0, logs: 0 }"
    );
}

#[compio::test]
async fn logs_sharing_a_cache_keep_their_chunks_apart() {
    let (first_dir, second_dir) = (temp_dir(), temp_dir());
    let cache = Cache::new(64 * CHUNK);
    let first = builder(first_dir.path())
        .cache(&cache)
        .open()
        .await
        .expect("opens");
    let second = builder(second_dir.path())
        .cache(&cache.clone())
        .open()
        .await
        .expect("opens");
    assert!(format!("{cache:?}").contains("logs: 2"), "{cache:?}");
    append_all(&first, 0..300).await;
    append_all(&second, 0..100).await;
    let key = ChunkKey::new(0, 0);
    let mine = shared(&first).cache.borrow().get(key).expect("cached");
    let theirs = shared(&second).cache.borrow().get(key).expect("cached");
    assert!(!Rc::ptr_eq(&mine, &theirs), "one key, a chunk per log");
    assert_eq!(cache.used(), used(&first) + used(&second));
    assert!(used(&first) > used(&second), "the first log wrote more");
    read_all(&first, 0, 300).await;
    read_all(&second, 0, 100).await;
}

#[compio::test]
async fn a_busy_log_makes_room_from_its_own_chunks() {
    let (quiet_dir, busy_dir) = (temp_dir(), temp_dir());
    let cache = Cache::new(8 * CHUNK);
    let quiet = builder(quiet_dir.path())
        .cache(&cache)
        .open()
        .await
        .expect("opens");
    let busy = builder(busy_dir.path())
        // Ignored: the shared cache's limit applies.
        .memory_limit(1)
        .cache(&cache)
        .open()
        .await
        .expect("opens");
    append_all(&quiet, 0..100).await;
    let quiet_used = used(&quiet);
    assert!(quiet_used > 0 && quiet_used <= 4 * CHUNK, "{quiet_used}");
    append_all(&busy, 0..3000).await;
    assert_eq!(used(&quiet), quiet_used, "the quiet log kept its chunks");
    assert!(
        cache.used() <= 8 * CHUNK,
        "{} over the limit with nothing held",
        cache.used()
    );
    assert!(used(&busy) >= 8 * CHUNK - quiet_used - CHUNK);
    let evicted = shared(&busy).cache.borrow().evictions();
    assert!(evicted > 0, "the busy log churned through its own chunks");
    assert_eq!(shared(&quiet).cache.borrow().evictions(), 0);
    read_all(&quiet, 0, 100).await;
    read_all(&busy, 0, 3000).await;
}

#[compio::test]
async fn a_log_gives_back_exactly_its_share() {
    let dirs = [temp_dir(), temp_dir(), temp_dir(), temp_dir()];
    let cache = Cache::new(128 * CHUNK);
    let mut logs = Vec::new();
    for dir in &dirs {
        let log = builder(dir.path())
            .cache(&cache)
            .open()
            .await
            .expect("opens");
        append_all(&log, 0..1500).await;
        logs.push(log);
    }
    let shares: Vec<usize> = logs.iter().map(used).collect();
    assert_eq!(cache.used(), shares.iter().sum::<usize>());

    let trimmed = logs.pop().expect("four logs");
    trimmed.trim(1000).await.expect("trims");
    assert!(used(&trimmed) < shares[3], "the trim dropped its chunks");
    trimmed.truncate(1200).await.expect("truncates");
    assert_eq!(
        cache.used(),
        shares[..3].iter().sum::<usize>() + used(&trimmed),
        "the others kept theirs"
    );

    trimmed.close().await.expect("closes");
    assert_eq!(cache.used(), shares[..3].iter().sum::<usize>());
    let deleted = logs.pop().expect("three logs");
    deleted.delete().await.expect("deletes");
    assert_eq!(cache.used(), shares[..2].iter().sum::<usize>());
    let dropped = logs.pop().expect("two logs");
    drop(dropped);
    assert_eq!(
        cache.used(),
        shares[0],
        "dropping a log gives its share back"
    );
    assert!(format!("{cache:?}").contains("logs: 1"), "{cache:?}");
    read_all(&logs[0], 0, 1500).await;
}

#[compio::test]
async fn a_cache_too_small_for_the_log_is_refused() {
    let dir = temp_dir();
    let refused = builder(dir.path())
        .cache(&Cache::new(2 * CHUNK - 1))
        .open()
        .await;
    assert!(
        matches!(
            refused,
            Err(crate::Error::InvalidOption { name: "cache", .. })
        ),
        "{refused:?}"
    );
}
