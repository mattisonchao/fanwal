use std::rc::Rc;

use fanwal_cache::ChunkKey;

use super::*;
use crate::Log;
use crate::testing::{CHUNK, append_all, builder, read_all, shared, temp_dir};

/// A buffer whose whole memory, `memory` bytes, is its minimum.
fn own(memory: usize) -> Buffer {
    crate::testing::own_buffer(memory)
}

/// The memory `log`'s own chunks take in its cache.
fn used(log: &Log) -> usize {
    shared(log).cache.borrow().used()
}

#[test]
fn a_new_buffer_takes_two_chunks() {
    let permits = Permits::new(1 << 20);
    let buffer = Buffer::new(&permits).expect("there is room");
    assert_eq!(permits.used(), 2 * CHUNK_SIZE, "its minimum");
    assert_eq!(buffer.used(), 0);
    assert_eq!(
        format!("{buffer:?}"),
        "Buffer { min: 524288, reserved: 524288, used: 0, logs: 0 }"
    );
    assert!(format!("{:?}", Buffer::builder(&permits)).contains("min: 524288"));
    let refused = Buffer::builder(&permits)
        .min((1 << 20) - 2 * CHUNK_SIZE + 1)
        .build();
    assert!(
        matches!(refused, Err(Error::InvalidOption { name: "min", .. })),
        "{refused:?}"
    );
    let small = Buffer::builder(&permits)
        .min(100)
        .build()
        .expect("100 bytes");
    assert_eq!(permits.used(), 2 * CHUNK_SIZE + 100);
    drop((buffer, small));
    assert_eq!(permits.used(), 0, "dropped buffers give their memory back");
}

#[compio::test]
async fn logs_sharing_a_buffer_keep_their_chunks_apart() {
    let (first_dir, second_dir) = (temp_dir(), temp_dir());
    let buffer = own(64 * CHUNK);
    let first = builder(first_dir.path())
        .buffer(&buffer)
        .open()
        .await
        .expect("opens");
    let second = builder(second_dir.path())
        .buffer(&buffer.clone())
        .open()
        .await
        .expect("opens");
    assert!(format!("{buffer:?}").contains("logs: 2"), "{buffer:?}");
    append_all(&first, 0..300).await;
    append_all(&second, 0..100).await;
    let key = ChunkKey::new(0, 0);
    let mine = shared(&first).cache.borrow().get(key).expect("cached");
    let theirs = shared(&second).cache.borrow().get(key).expect("cached");
    assert!(!Rc::ptr_eq(&mine, &theirs), "one key, a chunk per log");
    assert_eq!(buffer.used(), used(&first) + used(&second));
    assert!(used(&first) > used(&second), "the first log wrote more");
    read_all(&first, 0, 300).await;
    read_all(&second, 0, 100).await;
}

#[compio::test]
async fn a_busy_log_makes_room_from_its_own_chunks() {
    let (quiet_dir, busy_dir) = (temp_dir(), temp_dir());
    let buffer = own(8 * CHUNK);
    let quiet = builder(quiet_dir.path())
        .buffer(&buffer)
        .open()
        .await
        .expect("opens");
    let busy = builder(busy_dir.path())
        .buffer(&buffer)
        .open()
        .await
        .expect("opens");
    append_all(&quiet, 0..100).await;
    let quiet_used = used(&quiet);
    assert!(quiet_used > 0 && quiet_used <= 4 * CHUNK, "{quiet_used}");
    append_all(&busy, 0..3000).await;
    assert_eq!(used(&quiet), quiet_used, "the quiet log kept its chunks");
    assert!(
        buffer.used() <= 8 * CHUNK,
        "{} over the limit with nothing held",
        buffer.used()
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
    let buffer = own(128 * CHUNK);
    let mut logs = Vec::new();
    for dir in &dirs {
        let log = builder(dir.path())
            .buffer(&buffer)
            .open()
            .await
            .expect("opens");
        append_all(&log, 0..1500).await;
        logs.push(log);
    }
    let shares: Vec<usize> = logs.iter().map(used).collect();
    assert_eq!(buffer.used(), shares.iter().sum::<usize>());

    let trimmed = logs.pop().expect("four logs");
    trimmed.trim(1000).await.expect("trims");
    assert!(used(&trimmed) < shares[3], "the trim dropped its chunks");
    trimmed.truncate(1200).await.expect("truncates");
    assert_eq!(
        buffer.used(),
        shares[..3].iter().sum::<usize>() + used(&trimmed),
        "the others kept theirs"
    );

    trimmed.close().await.expect("closes");
    assert_eq!(buffer.used(), shares[..3].iter().sum::<usize>());
    let deleted = logs.pop().expect("three logs");
    deleted.delete().await.expect("deletes");
    assert_eq!(buffer.used(), shares[..2].iter().sum::<usize>());
    let dropped = logs.pop().expect("two logs");
    drop(dropped);
    assert_eq!(
        buffer.used(),
        shares[0],
        "dropping a log gives its share back"
    );
    assert!(format!("{buffer:?}").contains("logs: 1"), "{buffer:?}");
    read_all(&logs[0], 0, 1500).await;
}

#[compio::test]
async fn a_log_without_a_buffer_has_one_of_its_own() {
    let dir = temp_dir();
    let log = Log::builder(dir.path())
        .io_mode(crate::testing::io_mode())
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..100).await;
    let buffer = shared(&log).options.buffer.clone().expect("made at open");
    assert_eq!(buffer.inner().permits().limit(), 64 << 20, "the default");
    assert_eq!(buffer.used(), used(&log), "the log's alone");
    read_all(&log, 0, 100).await;
}

#[test]
fn buffers_on_two_threads_share_one_permits() {
    // Each thread runs its own runtime and log over its own buffer; both
    // buffers take from one permits, which is all the threads share.
    let permits = Permits::new(12 * CHUNK_SIZE);
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let permits = permits.clone();
            #[allow(
                clippy::disallowed_methods,
                reason = "permits are what threads share: this test needs real ones"
            )]
            std::thread::spawn(move || {
                compio::runtime::Runtime::new()
                    .expect("a runtime")
                    .block_on(async move {
                        let dir = temp_dir();
                        let buffer = Buffer::builder(&permits)
                            .min(CHUNK_SIZE)
                            .build()
                            .expect("two minimums fit");
                        let log = Log::builder(dir.path())
                            .io_mode(crate::testing::io_mode())
                            .segment_size(4 * CHUNK_SIZE as u64)
                            .buffer(&buffer)
                            .open()
                            .await
                            .expect("opens");
                        let entry = vec![7_u8; 4000];
                        for _ in 0..4 {
                            let appends: Vec<_> = (0..500)
                                .map(|_| log.append(log.next_offset(), &entry))
                                .collect();
                            for append in appends {
                                append.await.expect("appends");
                            }
                        }
                        let mut cursor = log.cursor(0).expect("a cursor");
                        for offset in 0..2000 {
                            let read = cursor.next().await.expect("reads").expect("an entry");
                            assert_eq!(read.offset(), offset);
                            assert!(*read == entry[..]);
                        }
                        drop(cursor);
                        let evictions = shared(&log).cache.borrow().evictions();
                        let used = buffer.used();
                        log.close().await.expect("closes");
                        (evictions, used)
                    })
            })
        })
        .collect();
    let results: Vec<(u64, usize)> = threads
        .into_iter()
        .map(|thread| thread.join().expect("the thread finished"))
        .collect();
    // Each log wrote about 8 MB through about 3 MB of permits.
    for (evictions, used) in &results {
        assert!(
            *evictions > 0,
            "out of permits, each buffer evicted its own"
        );
        assert!(*used <= 12 * CHUNK_SIZE, "{used}");
    }
    assert_eq!(permits.used(), 0, "every buffer gave everything back");
}
