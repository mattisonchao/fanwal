//! Writes and syncs fail (EIO, ENOSPC) while a log takes batches of
//! appends and truncates. Each failure fails its batch, and the appends
//! after it not yet durable, with `WriteFailed` (or `DiskFull` at a
//! roll-over); the log recovers and takes appends again. Offsets go on from
//! the last durable entry with no hole, every entry gets bytes of its own
//! (offset and attempt), so an entry of a failed batch would show; no
//! cursor and no reopening, after a clean close or a power loss right
//! after the recovery, ever finds one.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use compio_sim::fs::{Disk, DiskFaults, DiskOp, OpFilter};
use fanwal::{Cursor, Error, Format, Log};

use common::{MAX_ENTRY, Settings, pause};

const DIR: &str = "/wal";

/// Longer than the longest wait between tries to recover.
const PAST_BACKOFF: Duration = Duration::from_millis(1100);

/// What the log must hold: the entries acknowledged, `[first, head)`.
struct Model {
    first: u64,
    head: u64,
    entries: BTreeMap<u64, Vec<u8>>,
    /// Bumped by every batch, so that an offset written again gets other
    /// bytes.
    attempt: u64,
    /// Batches that failed.
    failed: u64,
}

/// The bytes of the entry at `offset` written by batch `attempt`.
fn entry_bytes(offset: u64, attempt: u64) -> Vec<u8> {
    let mut bytes = common::entry(offset ^ (attempt << 24));
    bytes.truncate(MAX_ENTRY - 16);
    bytes[..8].copy_from_slice(&offset.to_le_bytes());
    bytes.extend_from_slice(&attempt.to_le_bytes());
    bytes
}

/// V1 or V2, as the seed decides.
fn draw_format() -> Format {
    if compio_sim::rand::chance(0.5) {
        Format::V1
    } else {
        Format::V2
    }
}

/// Appends one batch of 1 to 7 entries. Each append succeeds at the head
/// of the model, or fails because a write failed; none succeeds after one
/// failed. `true` when the whole batch succeeded.
async fn batch(log: &Log, model: &mut Model) -> bool {
    model.attempt += 1;
    let first = log.next_offset_for_tests();
    assert_eq!(first, model.head, "a batch starts at the head");
    let pending: Vec<_> = (first..first + compio_sim::rand::range(1..8))
        .map(|offset| {
            let bytes = entry_bytes(offset, model.attempt);
            let append = log.append(&bytes);
            (bytes, append)
        })
        .collect();
    let mut failed = false;
    for (bytes, append) in pending {
        match append.await {
            Ok(meta) => {
                assert!(!failed, "appends resolve in offset order");
                assert_eq!(meta.offset, model.head, "the offsets go on with no hole");
                model.entries.insert(meta.offset, bytes);
                model.head += 1;
            }
            Err(Error::WriteFailed(_) | Error::DiskFull) => failed = true,
            Err(other) => panic!("only a failed write fails an append: {other:?}"),
        }
    }
    if failed {
        model.failed += 1;
    }
    !failed
}

/// Truncates to an offset drawn in `(first, head]`, trying again (after
/// the longest wait) while a write fails.
async fn truncate(log: &Log, model: &mut Model) {
    if model.head <= model.first + 1 {
        return;
    }
    let to = compio_sim::rand::range(model.first + 1..model.head + 1);
    for _ in 0..20 {
        match log.truncate(to).await {
            Ok(()) => {
                model.entries.split_off(&to);
                model.head = to;
                assert_eq!(log.head(), to, "truncated");
                return;
            }
            // A failed read changes nothing; a failed write is finished by
            // the recovery.
            Err(Error::WriteFailed(_) | Error::Io(_)) => {
                compio::time::sleep(PAST_BACKOFF).await;
            }
            Err(other) => panic!("truncating to {to}: {other:?}"),
        }
    }
    panic!("the truncate to {to} never finished");
}

/// Reads with `cursor` up to the model's head, checking each entry's
/// bytes: an entry of a failed batch would have other bytes.
async fn follow(cursor: &mut Cursor, model: &Model) {
    while cursor.offset() < model.head {
        let at = cursor.offset();
        let read = cursor
            .next()
            .await
            .unwrap_or_else(|error| panic!("reading {at}: {error:?}"))
            .expect("the log is open");
        assert_eq!(read.offset(), at, "in offset order");
        assert!(
            *read == *model.entries[&at],
            "the entry at {at} is the one acknowledged there"
        );
    }
}

/// Checks that `log` holds exactly the model.
async fn check(log: &Log, model: &Model, when: &str) {
    assert_eq!(
        (log.first_offset(), log.head()),
        (model.first, model.head),
        "every acknowledged entry, and no other, {when}"
    );
    let mut cursor = log.cursor(model.first).expect("a cursor");
    follow(&mut cursor, model).await;
}

/// Batches and truncates on a log whose disk fails as `faults` set up;
/// then the disk is back, the log takes appends again, and it is closed
/// or loses power, and reopens holding just what was acknowledged. A step
/// truncates with chance `truncates`, else appends a batch.
async fn run(truncates: f64, faults: impl FnOnce()) {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let format = draw_format();
    let open = || settings.builder(dir).format(format).open();
    let log = open().await.expect("opens");
    let mut model = Model {
        first: 0,
        head: 0,
        entries: BTreeMap::new(),
        attempt: 0,
        failed: 0,
    };
    for _ in 0..5 {
        assert!(batch(&log, &mut model).await, "no failure yet");
    }
    let mut cursor = log.cursor(0).expect("a cursor");

    faults();
    for _ in 0..compio_sim::rand::range(20..60) {
        if compio_sim::rand::chance(truncates) {
            truncate(&log, &mut model).await;
            cursor = log.cursor(model.first).expect("a cursor");
        } else {
            batch(&log, &mut model).await;
        }
        follow(&mut cursor, &model).await;
        pause(5).await;
    }
    let disk = Disk::current();
    disk.stop_failing();
    disk.set_faults(DiskFaults::new());

    // Once the longest wait is over, the next batch recovers the log.
    compio::time::sleep(PAST_BACKOFF).await;
    for _ in 0..3 {
        assert!(batch(&log, &mut model).await, "the log recovered");
    }
    follow(&mut cursor, &model).await;
    check(&log, &model, "after the recovery").await;
    drop(cursor);
    if compio_sim::rand::chance(0.5) {
        // Power goes right after the recovery.
        drop(log);
        disk.power_loss();
    } else {
        log.close().await.expect("closes");
    }
    let log = open().await.expect("reopens");
    check(&log, &model, "reopened").await;
    assert!(
        batch(&log, &mut model).await,
        "the reopened log takes appends"
    );
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn failed_writes_and_syncs_fail_their_batch_and_the_log_recovers() {
    run(0.1, || {
        // A few failures, of what writing a batch, rolling over and
        // truncating do, one at a time or in a row: writes, and some of
        // the rarer operations.
        let kinds = [
            DiskOp::Sync,
            DiskOp::DataSync,
            DiskOp::DirSync,
            DiskOp::Truncate,
            DiskOp::Rename,
            DiskOp::Unlink,
        ];
        let fail = |kind: DiskOp, first: u64| {
            let errno = if compio_sim::rand::chance(0.5) {
                libc::EIO
            } else {
                libc::ENOSPC
            };
            for nth in first..first + compio_sim::rand::range(1..4) {
                Disk::current().fail_at(nth, errno, OpFilter::any().under(DIR).kinds([kind]));
            }
        };
        let mut first = 0;
        for _ in 0..compio_sim::rand::range(1..5) {
            first += compio_sim::rand::range(1..15);
            fail(DiskOp::Write, first);
        }
        for _ in 0..compio_sim::rand::range(0..4) {
            let at = usize::try_from(compio_sim::rand::below(kinds.len() as u64)).expect("small");
            fail(kinds[at], compio_sim::rand::range(1..6));
        }
    })
    .await;
}

/// fsyncgate: a failed fsync drops the file's dirty pages, and a second
/// fsync succeeds with nothing to write. fanwal never syncs a failed write
/// again: it writes it again. compio-sim drops dirty pages only on a failed
/// `fsync` or `fdatasync`, and fanwal writes segments with `O_DSYNC`, so
/// the failures land where fanwal syncs: making a segment file without one
/// made ready (truncates, mostly, so they come often here).
#[compio_sim::test]
async fn failed_fsyncs_that_drop_dirty_pages_are_recovered_from() {
    run(0.4, || {
        Disk::current().set_faults(DiskFaults::new().fsync_failure(0.3));
    })
    .await;
}

/// A write that fails because the disk is full inside a segment fails its
/// batch with `WriteFailed`, whose cause says so, and the log goes on once
/// there is room.
#[compio_sim::test]
async fn no_room_inside_a_segment_fails_the_batch_and_the_log_goes_on() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings.builder(dir).open().await.expect("opens");
    let appender = common::Appender::new(&log);
    Disk::current().fail_at(
        compio_sim::rand::range(1..40),
        libc::ENOSPC,
        OpFilter::any().under(dir).kinds([DiskOp::Write]),
    );
    let failed = loop {
        let pending: Vec<_> = (0..compio_sim::rand::range(1..6))
            .map(|_| appender.append())
            .collect();
        let mut failed = None;
        for append in pending {
            if let Err(error) = append.await {
                failed.get_or_insert(error);
            }
        }
        if let Some(error) = failed {
            break error;
        }
        pause(3).await;
    };
    let Error::WriteFailed(cause) = &failed else {
        panic!("no room inside a segment fails the batch: {failed:?}");
    };
    assert_eq!(
        cause.raw_os_error(),
        Some(libc::ENOSPC),
        "the cause is the full disk: {cause:?}"
    );
    let head = log.head();
    let next = appender.append().await.expect("the log goes on");
    assert_eq!(next.offset, head, "at the head");
    common::check_range(&log, 0, head + 1).await;
    log.close().await.expect("closes");
    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(
        log.head(),
        head + 1,
        "every acknowledged entry, and no other"
    );
    common::check_range(&log, 0, head + 1).await;
    log.close().await.expect("closes");
}
