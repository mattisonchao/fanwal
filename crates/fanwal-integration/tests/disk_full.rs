//! The disk runs out of space. Without room for the next segment, the
//! appends that needed it fail with `DiskFull`, nothing of theirs is
//! written, and the log goes on: the next batch starts the segment. (No
//! room inside a segment is a failed write: see `disk_errors.rs`.) A panic
//! in the writer stops the log, and every later call says why.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::{CommitWatch, Error, Format, Log};
use std::path::Path;

use common::{Appender, Settings, SimHooks, check_live, check_range, entry, pause};

const DIR: &str = "/wal";

/// V1 or V2, as the seed decides.
fn draw_format() -> Format {
    if compio_sim::rand::chance(0.5) {
        Format::V1
    } else {
        Format::V2
    }
}

/// Fails the next `count` size changes of files in the log's directory
/// with `ENOSPC`: making the next segment file and preallocating it.
fn no_room_for_segments(count: u64) {
    for n in 1..=count {
        Disk::current().fail_at(
            n,
            libc::ENOSPC,
            OpFilter::any().under(DIR).kinds([DiskOp::Truncate]),
        );
    }
}

/// What batches of appends came to.
#[derive(Default)]
struct Outcome {
    /// Entries acknowledged.
    acked: u64,
    /// Bytes of the entries acknowledged.
    bytes: u64,
    /// Appends that failed with `DiskFull`.
    disk_full: u64,
}

/// Appends batches of 1 to 7 entries until `bytes` more are acknowledged.
/// Every append succeeds or fails with `DiskFull`, and the ones that
/// succeed get the offsets after the head: a full disk leaves no gap.
async fn append_bytes(log: &Log, bytes: u64) -> Outcome {
    let appender = Appender::new(log);
    let mut outcome = Outcome::default();
    while outcome.bytes < bytes {
        let pending: Vec<_> = (0..compio_sim::rand::range(1..8))
            .map(|_| appender.append())
            .collect();
        for append in pending {
            match append.await {
                Ok(meta) => {
                    assert!(meta.offset < log.head(), "acknowledged once durable");
                    outcome.acked += 1;
                    outcome.bytes += entry(meta.offset).len() as u64;
                }
                Err(Error::DiskFull) => outcome.disk_full += 1,
                Err(other) => panic!("only a full disk fails an append: {other:?}"),
            }
        }
        pause(3).await;
    }
    outcome
}

#[compio_sim::test]
async fn no_room_for_the_next_segment_fails_only_its_batch() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let format = draw_format();
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("opens");
    // Part of a segment first, so that the full disk hits a roll-over at a
    // random point of a batch.
    let start = compio_sim::rand::range(0..settings.segment_size());
    append_bytes(&log, start).await;

    // Two at least: the file made ready beside the writer, then the one
    // the roll-over makes when that failed.
    no_room_for_segments(compio_sim::rand::range(2..6));
    let outcome = append_bytes(&log, 3 * settings.segment_size()).await;
    Disk::current().stop_failing();
    assert!(outcome.acked > 0, "the log went on");
    assert!(outcome.disk_full > 0, "a roll-over found the disk full");
    check_range(&log, log.first_offset(), log.head()).await;
    let head = log.head();
    log.close().await.expect("closes");

    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), head, "every acknowledged entry, and no other");
    check_range(&log, log.first_offset(), head).await;
    append_bytes(&log, settings.segment_size()).await;
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn a_close_with_appends_waiting_for_a_full_disk_closes() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let format = draw_format();
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("opens");
    // Fill the segment, then queue appends that need the next one.
    let appender = Appender::new(&log);
    no_room_for_segments(16);
    let mut pending = Vec::new();
    let mut queued = 0;
    while queued < settings.segment_size() + 4096 {
        queued += entry(log.next_offset()).len() as u64;
        pending.push(appender.append());
    }
    log.clone().close().await.expect("closes");
    let mut disk_full = 0;
    for append in pending {
        match append.await {
            Ok(_) => {}
            Err(Error::DiskFull) => disk_full += 1,
            Err(other) => panic!("only a full disk fails an append: {other:?}"),
        }
    }
    assert!(disk_full > 0, "the appends past the segment found no room");
    Disk::current().stop_failing();
    let head = log.head();
    drop(log);
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), head, "the appends acknowledged, and no other");
    check_range(&log, 0, head).await;
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn a_writer_panic_stops_the_log() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let format = draw_format();
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("opens");
    let appender = Appender::new(&log);
    let panic_after = compio_sim::rand::range(0..20);
    let mut batches = 0;
    let mut acked = None;
    let failed = loop {
        if batches == panic_after {
            log.inject_writer_panic();
        }
        batches += 1;
        let pending: Vec<_> = (0..compio_sim::rand::range(1..6))
            .map(|_| appender.append())
            .collect();
        let mut failed = None;
        for append in pending {
            match append.await {
                Ok(meta) => {
                    assert!(failed.is_none(), "no append succeeds after one fails");
                    acked = Some(meta.offset);
                }
                Err(error) => failed = Some(error),
            }
        }
        if let Some(error) = failed {
            break error;
        }
        pause(3).await;
    };
    let panicked = |error: &Error| matches!(error, Error::Failed(cause) if cause.to_string().contains("panicked"));
    assert!(
        panicked(&failed),
        "the appends fail with the panic: {failed:?}"
    );
    let late = log.append(log.next_offset(), b"late").await;
    assert!(
        late.as_ref().is_err_and(panicked),
        "later appends: {late:?}"
    );
    let truncate = log.truncate(0).await;
    assert!(
        truncate.as_ref().is_err_and(panicked),
        "truncates: {truncate:?}"
    );
    let closed = log.clone().close().await;
    assert!(closed.as_ref().is_err_and(panicked), "close: {closed:?}");
    let head = log.head();
    drop(log);

    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("reopens");
    if let Some(acked) = acked {
        assert!(log.head() > acked, "every acknowledged entry is there");
    }
    assert!(log.head() >= head, "and every durable one");
    check_range(&log, 0, log.head()).await;
    log.close().await.expect("closes");
}

/// The disk is full at a roll-over: `on_disk_full` fires, the application
/// applies what it has (here, everything), the trimmer removes the sealed
/// segments, and the next appends succeed.
#[compio_sim::test]
async fn a_full_disk_then_a_trim_then_appends_succeed() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let applied = CommitWatch::new(None);
    let hooks = SimHooks::new(&applied, 5, 0.0);
    let disk_full = hooks.disk_full.clone();
    let log = settings
        .builder(dir)
        .format(draw_format())
        .commit_watch(&applied)
        .hooks(hooks)
        .open()
        .await
        .expect("opens");
    append_bytes(&log, 2 * settings.segment_size()).await;
    no_room_for_segments(compio_sim::rand::range(2..6));
    let outcome = append_bytes(&log, 2 * settings.segment_size()).await;
    assert!(outcome.disk_full > 0, "a roll-over found the disk full");
    for _ in 0..100 {
        if disk_full.get() > 0 {
            break;
        }
        pause(10).await;
    }
    assert!(disk_full.get() > 0, "on_disk_full fired");
    Disk::current().stop_failing();
    // The application frees space: everything is applied.
    applied.set(log.head() - 1);
    let mut first = log.first_offset();
    for _ in 0..100 {
        first = log.first_offset();
        if first > 0 {
            break;
        }
        pause(10).await;
    }
    assert!(first > 0, "the trimmer removed the sealed segments");
    let after = append_bytes(&log, settings.segment_size()).await;
    assert_eq!(after.disk_full, 0, "appends succeed again");
    check_live(&log).await;
    log.close().await.expect("closes");
}
