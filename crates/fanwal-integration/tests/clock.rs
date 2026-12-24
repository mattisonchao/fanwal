//! A log reads the time from the runtime's clock, so under compio-sim cursor
//! TTLs and cache expiry follow virtual time: a cursor idle past its TTL
//! loses its chunk however little real time passed, a cursor idle within it
//! keeps it, and a seed replays identically.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::path::Path;
use std::time::Duration;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::Log;

use common::{BLOCK, MAX_ENTRY, append_all, own_buffer};

const DIR: &str = "/wal";

/// Reads the log's segment files have had.
fn disk_reads() -> u64 {
    Disk::current().ops(&OpFilter::any().under(DIR).kinds([DiskOp::Read]))
}

/// Reads the whole log with a new cursor.
async fn read_through(log: &Log) {
    let mut reader = log.cursor(0).expect("a cursor at the start");
    for _ in 0..400 {
        reader.next().await.expect("reads").expect("an entry");
    }
}

/// A cursor reads one entry and idles for `idle` of virtual time while
/// another reads the whole log through a buffer with room for two segments'
/// chunks; returns how many reads from disk the idle cursor's next entry
/// takes.
async fn idle_cursor_reads(idle: Duration) -> u64 {
    let log = Log::builder(Path::new(DIR))
        .segment_size(2 * BLOCK as u64)
        .buffer(&own_buffer(4 * BLOCK))
        .max_entry_size(MAX_ENTRY)
        .prefetch(0)
        .cursor_ttl(Duration::from_secs(1))
        .open()
        .await
        .expect("opens");
    // The idle cursor's next entry in a record of its own, so that reading
    // it takes its chunk.
    append_all(&log, 0..1).await;
    append_all(&log, 1..2).await;
    append_all(&log, 2..400).await;
    let mut idler = log.cursor(0).expect("a cursor at the start");
    idler.next().await.expect("reads").expect("an entry");

    // The cache checks for idle cursors when it needs room: once now, when
    // the idle cursor counts as just active, and again after `idle`. Only
    // then, if its TTL has passed, does its chunk make room.
    read_through(&log).await;
    compio::time::sleep(idle).await;
    read_through(&log).await;
    let before = disk_reads();
    let read = idler.next().await.expect("reads").expect("an entry");
    assert_eq!(read.offset(), 1, "the idle cursor goes on where it was");
    let reads = disk_reads() - before;
    log.close().await.expect("closes");
    reads
}

#[compio_sim::test]
async fn a_cursor_idle_past_its_ttl_in_virtual_time_gives_up_its_chunk() {
    // A minute of virtual time passes in no real time at all.
    assert!(
        idle_cursor_reads(Duration::from_secs(60)).await > 0,
        "the idle cursor's chunk was evicted: it reads from disk"
    );
}

#[compio_sim::test]
async fn a_cursor_idle_within_its_ttl_keeps_its_chunk() {
    assert_eq!(
        idle_cursor_reads(Duration::from_millis(10)).await,
        0,
        "the idle cursor's chunk stayed cached"
    );
}

/// The same seed twice gives the same trace, through the TTL path.
#[test]
fn ttl_expiry_replays_for_a_seed() {
    compio_sim::runner::Config::from_env()
        .check_determinism(true)
        .run("ttl_expiry_replays_for_a_seed", || async {
            idle_cursor_reads(Duration::from_secs(60)).await;
        });
}
