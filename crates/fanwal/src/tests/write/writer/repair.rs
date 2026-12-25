use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::path::Path;
use std::pin::pin;
use std::task::Poll;

use super::*;
use crate::testing::{append_all, builder, entry, read_all, temp_dir, v1_builder};
use crate::{EntryMeta, Hooks, Log, LogBuilder};

/// The bytes of an entry of a batch that failed: they must never be read,
/// nor found on disk once the log recovered.
fn lost(offset: u64) -> Vec<u8> {
    let mut bytes = b"LOST-ENTRY-".to_vec();
    bytes.extend_from_slice(&offset.to_be_bytes());
    bytes.resize(3000, 0xA5);
    bytes
}

/// Hooks that count the failures they hear of.
#[derive(Clone, Default)]
struct Failures {
    write_errors: Rc<RefCell<Vec<String>>>,
    failed: Rc<Cell<usize>>,
}

impl Hooks for Failures {
    async fn on_write_error(&self, error: Arc<io::Error>) {
        self.write_errors.borrow_mut().push(error.to_string());
    }

    async fn on_failed(&self, _error: Arc<io::Error>) {
        self.failed.set(self.failed.get() + 1);
    }
}

/// Appends `lost(offset)` for each offset, as one batch, and checks that
/// every append fails with [`Error::WriteFailed`].
async fn append_failing(log: &Log, offsets: std::ops::Range<u64>) {
    let appends: Vec<_> = offsets
        .map(|offset| log.append(offset, &lost(offset)))
        .collect();
    for append in appends {
        let result = append.await;
        assert!(
            matches!(&result, Err(Error::WriteFailed(cause)) if cause.to_string().contains("injected")),
            "an append of the failed batch fails, and says why: {result:?}"
        );
    }
}

/// The log's files hold none of the bytes of a failed batch.
fn no_trace_of_lost(dir: &Path, offsets: std::ops::Range<u64>) {
    for name in std::fs::read_dir(dir).expect("lists").flatten() {
        let bytes = std::fs::read(name.path()).expect("reads");
        for offset in offsets.clone() {
            let marker = &lost(offset)[..19];
            assert!(
                !bytes.windows(marker.len()).any(|window| window == marker),
                "{} holds the failed entry {offset}",
                name.path().display()
            );
        }
    }
}

/// Polls `future` once: `Some` with its output if it was ready.
async fn poll_once<F: Future>(future: F) -> Option<F::Output> {
    let mut future = pin!(future);
    poll_fn(|cx| {
        Poll::Ready(match future.as_mut().poll(cx) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        })
    })
    .await
}

/// A failed write, then a failed sync whose bytes landed, then appends
/// that succeed: the offsets go on from the last durable entry with no
/// hole, the V1 CRC chain with no gap, and nothing of the failed batches is
/// read, kept on disk, or found again by reopening.
async fn write_then_sync_fail_then_recover(make: fn(&Path) -> LogBuilder) {
    let dir = temp_dir();
    let hooks = Failures::default();
    let log = make(dir.path())
        .hooks(hooks.clone())
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..5).await;
    let before: EntryMeta = log
        .append(log.next_offset(), &entry(5))
        .await
        .expect("appends");

    inject(&[Fault::Write]);
    append_failing(&log, 6..9).await;
    assert_eq!(log.head(), 6, "the head stays at the last durable entry");
    inject(&[Fault::Sync]);
    append_failing(&log, 6..10).await;
    assert_eq!(log.head(), 6, "the head never moves past durable data");

    let after = log
        .append(log.next_offset(), &entry(6))
        .await
        .expect("the log took appends again");
    assert_eq!(after.offset, 6, "the offsets go on with no hole");
    assert_eq!(
        after.previous_checksum, before.checksum,
        "the CRC chain goes on from the last durable entry"
    );
    assert_eq!(
        hooks.write_errors.borrow().len(),
        2,
        "each failed write is heard of"
    );
    assert_eq!(hooks.failed.get(), 0, "the log never stopped");
    log.close().await.expect("closes");
    // The entry written after is shorter than the failed batch: what is
    // left of it past that entry was zeroed.
    no_trace_of_lost(dir.path(), 6..10);

    let log = make(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 7, "every acknowledged entry, and no other");
    append_all(&log, 7..12).await;
    log.close().await.expect("closes");
    let log = make(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 12, "every acknowledged entry, and no other");
    read_all(&log, 0, 12).await;
    log.close().await.expect("closes");
}

#[compio::test]
async fn v2_recovers_from_a_failed_write_and_a_failed_sync() {
    write_then_sync_fail_then_recover(builder).await;
}

#[compio::test]
async fn v1_recovers_from_a_failed_write_and_a_failed_sync() {
    write_then_sync_fail_then_recover(v1_builder).await;
}

/// A failed sync of a batch whose bytes landed, while a cursor waits at
/// the head: the cursor never sees them, and reads what is written there
/// next.
async fn a_cursor_never_sees_a_failed_batch(make: fn(&Path) -> LogBuilder) {
    let dir = temp_dir();
    let log = make(dir.path()).open().await.expect("opens");
    append_all(&log, 0..3).await;
    let mut cursor = log.cursor(0).expect("a cursor");
    for offset in 0..3 {
        let read = cursor.next().await.expect("reads").expect("open");
        assert_eq!(read.offset(), offset, "in order");
    }
    inject(&[Fault::Sync]);
    append_failing(&log, 3..6).await;
    assert!(
        poll_once(cursor.next()).await.is_none(),
        "the cursor waits at the head"
    );
    let mut late = log.cursor(3).expect("a cursor at the head");
    assert!(
        poll_once(late.next()).await.is_none(),
        "a new cursor at the head waits too"
    );
    append_all(&log, 3..6).await;
    for offset in 3..6 {
        let read = cursor.next().await.expect("reads").expect("open");
        assert_eq!(read.offset(), offset, "in order");
        assert!(
            *read == *entry(offset),
            "the entry written after, not the failed one"
        );
        let read = late.next().await.expect("reads").expect("open");
        assert!(
            *read == *entry(offset),
            "the entry written after, not the failed one"
        );
    }
    log.close().await.expect("closes");
}

#[compio::test]
async fn v2_cursors_never_see_a_failed_batch() {
    a_cursor_never_sees_a_failed_batch(builder).await;
}

#[compio::test]
async fn v1_cursors_never_see_a_failed_batch() {
    a_cursor_never_sees_a_failed_batch(v1_builder).await;
}

/// While the disk still fails, appends fail too, and the log tries to
/// recover again only once a wait that doubles each time is over.
#[compio::test]
async fn a_failing_recovery_backs_off() {
    let dir = temp_dir();
    let hooks = Failures::default();
    let log = builder(dir.path())
        .hooks(hooks.clone())
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..4).await;
    inject(&[Fault::Write, Fault::Repair, Fault::Repair]);
    // The write fails, and so does the first try to recover, at once.
    append_failing(&log, 4..6).await;
    assert_eq!(faults_left(), 1, "one try so far");
    // Too soon for another try: the append fails without one.
    append_failing(&log, 4..5).await;
    assert_eq!(faults_left(), 1, "no try within the first wait");
    compio::time::sleep(FIRST_BACKOFF + Duration::from_millis(5)).await;
    append_failing(&log, 4..5).await;
    assert_eq!(faults_left(), 0, "a second try after the wait");
    // The wait doubled: half of it is too soon.
    compio::time::sleep(FIRST_BACKOFF + Duration::from_millis(5)).await;
    append_failing(&log, 4..5).await;
    compio::time::sleep(FIRST_BACKOFF * 2).await;
    append_all(&log, 4..8).await;
    read_all(&log, 0, 8).await;
    assert_eq!(
        hooks.write_errors.borrow().len(),
        3,
        "the failed write and both failed tries are heard of"
    );
    log.close().await.expect("closes");
}

/// A truncate whose changes fail, and whose recovery fails too, returns
/// the failure; the next append finishes it first.
async fn a_failed_truncate_is_finished(make: fn(&Path) -> LogBuilder) {
    let dir = temp_dir();
    let log = make(dir.path()).open().await.expect("opens");
    append_all(&log, 0..40).await;
    inject(&[Fault::Truncate, Fault::Repair]);
    let truncated = log.truncate(25).await;
    assert!(
        matches!(&truncated, Err(Error::WriteFailed(_))),
        "the truncate failed: {truncated:?}"
    );
    compio::time::sleep(FIRST_BACKOFF + Duration::from_millis(5)).await;
    // Made while the truncate wasn't finished: the truncate drops it.
    let dropped = log.append(log.next_offset(), &entry(40)).await;
    assert!(
        matches!(dropped, Err(Error::OutOfRange { head: 25 })),
        "the recovery finished the truncate, which dropped the append: {dropped:?}"
    );
    let next = log
        .append(log.next_offset(), &entry(25))
        .await
        .expect("appends again");
    assert_eq!(next.offset, 25, "after the new head");
    assert_eq!(log.head(), 26, "the truncate is done");
    read_all(&log, 0, 26).await;
    log.close().await.expect("closes");
    let log = make(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 26, "as the log was");
    read_all(&log, 0, 26).await;
    log.close().await.expect("closes");
}

#[compio::test]
async fn v2_a_failed_truncate_is_finished_by_the_recovery() {
    a_failed_truncate_is_finished(builder).await;
}

#[compio::test]
async fn v1_a_failed_truncate_is_finished_by_the_recovery() {
    a_failed_truncate_is_finished(v1_builder).await;
}

/// A reset whose changes fail, and whose recovery fails too, returns the
/// failure; the next append finishes it first, with the chain seed it was
/// given.
async fn a_failed_reset_is_finished(make: fn(&Path) -> LogBuilder, v1: bool) {
    for offset in [10, 500] {
        let dir = temp_dir();
        let log = make(dir.path()).open().await.expect("opens");
        append_all(&log, 0..40).await;
        inject(&[Fault::Truncate, Fault::Repair]);
        let reset = log.reset(offset, 0x5EED).await;
        assert!(
            matches!(&reset, Err(Error::WriteFailed(_))),
            "the reset failed: {reset:?}"
        );
        compio::time::sleep(FIRST_BACKOFF + Duration::from_millis(5)).await;
        // Made while the reset wasn't finished: the reset drops it.
        let dropped = log.append(log.next_offset(), &entry(40)).await;
        assert!(
            matches!(dropped, Err(Error::OutOfRange { head }) if head == offset),
            "the recovery finished the reset, which dropped the append: {dropped:?}"
        );
        let next = log
            .append(offset, &entry(offset))
            .await
            .expect("appends again");
        assert_eq!(next.offset, offset, "at the reset's offset");
        assert_eq!(
            next.previous_checksum,
            v1.then_some(0x5EED),
            "chained from the seed"
        );
        assert_eq!(
            (log.first_offset(), log.head()),
            (offset, offset + 1),
            "done"
        );
        log.close().await.expect("closes");
        let log = make(dir.path()).open().await.expect("reopens");
        assert_eq!(
            (log.first_offset(), log.head()),
            (offset, offset + 1),
            "kept"
        );
        read_all(&log, offset, offset + 1).await;
        log.close().await.expect("closes");
    }
}

#[compio::test]
async fn v2_a_failed_reset_is_finished_by_the_recovery() {
    a_failed_reset_is_finished(builder, false).await;
}

#[compio::test]
async fn v1_a_failed_reset_is_finished_by_the_recovery() {
    a_failed_reset_is_finished(v1_builder, true).await;
}

/// A reset whose changes fail once is done again at once, and succeeds.
#[compio::test]
async fn a_reset_that_fails_once_succeeds() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..40).await;
    inject(&[Fault::Truncate]);
    log.reset(12, 3).await.expect("done again at once");
    assert_eq!((log.first_offset(), log.head()), (12, 12), "reset");
    let next = log.append(12, &entry(12)).await.expect("appends");
    assert_eq!(next.previous_checksum, Some(3), "chained from the seed");
    log.close().await.expect("closes");
}

/// A truncate whose changes fail once is done again at once, and succeeds.
#[compio::test]
async fn a_truncate_that_fails_once_succeeds() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..40).await;
    inject(&[Fault::Truncate]);
    log.truncate(12).await.expect("done again at once");
    assert_eq!(log.head(), 12, "truncated");
    append_all(&log, 12..20).await;
    read_all(&log, 0, 20).await;
    log.close().await.expect("closes");
}

/// While a failed truncate waits to be finished, a trim waits for it: it
/// tries to finish it first, and fails while it can't.
#[compio::test]
async fn a_trim_finishes_a_failed_truncate_first() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..400).await;
    inject(&[Fault::Truncate, Fault::Repair, Fault::Repair]);
    assert!(log.truncate(300).await.is_err(), "the truncate failed");
    compio::time::sleep(FIRST_BACKOFF + Duration::from_millis(5)).await;
    let trimmed = log.trim(100).await;
    assert!(
        matches!(&trimmed, Err(Error::WriteFailed(_))),
        "the trim fails while the truncate can't be finished: {trimmed:?}"
    );
    compio::time::sleep(FIRST_BACKOFF * 3).await;
    log.trim(100).await.expect("the truncate, then the trim");
    assert_eq!(log.head(), 300, "the truncate is done");
    read_all(&log, log.first_offset(), 300).await;
    log.close().await.expect("closes");
}

/// A close while the log can't recover tries once more, fails with why,
/// and closes; reopening finds what was acknowledged.
#[compio::test]
async fn a_close_while_recovering_tries_once_more() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    inject(&[Fault::Sync, Fault::Repair, Fault::Repair]);
    append_failing(&log, 10..12).await;
    let closed = log.clone().close().await;
    assert!(
        matches!(&closed, Err(Error::WriteFailed(_))),
        "the close says the log didn't recover: {closed:?}"
    );
    assert_eq!(faults_left(), 0, "the close tried once more");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert!(log.head() >= 10, "every acknowledged entry is there");
    read_all(&log, 0, 10).await;
    log.close().await.expect("closes");
}

/// A close right after a failed write that recovered closes cleanly.
#[compio::test]
async fn a_close_after_a_recovery_succeeds() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    inject(&[Fault::Write]);
    let failing = log.append(log.next_offset(), &lost(10));
    log.clone().close().await.expect("closes");
    assert!(
        matches!(failing.await, Err(Error::WriteFailed(_))),
        "the append written by the close failed"
    );
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 10, "no entry of the failed batch");
    log.close().await.expect("closes");
    no_trace_of_lost(dir.path(), 10..11);
}

/// The tail of a failed write reaches past its bytes, never before.
#[test]
fn a_tail_reaches_past_a_failed_write() {
    let tail = Tail {
        base: 0,
        format: Format::V2,
        position: 100,
        end: 100,
        last: Some(4),
        crc: 7,
    };
    assert_eq!(tail.reaching(50).end, 150, "past the write");
    assert_eq!(tail.reaching(50).reaching(10).end, 150, "never back");
}

/// Errors other than a failed write or sync are not recovered from.
#[test]
fn only_write_failures_are_recovered_from() {
    assert!(
        write_cause(Error::Corrupt {
            segment: 0,
            position: 3
        })
        .is_err(),
        "corruption is given back"
    );
    assert!(
        write_cause(Error::Io(io::Error::other("eio"))).is_ok(),
        "an I/O error is a failed write"
    );
    let sealed = segment_write_error(fanwal_segment::SegmentError::ReadOnly { base: 4 });
    assert!(
        matches!(sealed, Error::Failed(_)),
        "a write to a sealed segment is a broken invariant: {sealed:?}"
    );
}

/// Hooks that keep every default.
struct Defaults;

impl Hooks for Defaults {}

/// Hooks that don't hear of failed writes go on as the log does.
#[compio::test]
async fn hooks_by_default_ignore_failed_writes() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .hooks(Defaults)
        .open()
        .await
        .expect("opens");
    inject(&[Fault::Write]);
    append_failing(&log, 0..2).await;
    append_all(&log, 0..2).await;
    log.close().await.expect("closes");
}

/// A roll-over that fails, and then fails to remove the file it made: the
/// log takes no appends until the file is gone, durably, as a later crash
/// mustn't find it beside the entries the segment before takes.
async fn a_failed_roll_over_removes_its_file(make: fn(&Path) -> LogBuilder) {
    let dir = temp_dir();
    let log = make(dir.path()).open().await.expect("opens");
    inject(&[Fault::RollOver, Fault::Cleanup, Fault::Repair]);
    let mut offset = 0;
    let failed = loop {
        match log.append(offset, &entry(offset)).await {
            Ok(_) => offset += 1,
            Err(error) => break error,
        }
        assert!(offset < 10_000, "a roll-over came");
    };
    assert!(
        matches!(failed, Error::WriteFailed(_)),
        "the batch that needed the segment failed: {failed:?}"
    );
    let head = log.head();
    assert_eq!(head, offset, "what was acknowledged");
    assert_eq!(faults_left(), 1, "the removal failed");
    append_failing(&log, head..head + 1).await;
    assert_eq!(faults_left(), 0, "the next append tried to remove it again");
    compio::time::sleep(FIRST_BACKOFF + Duration::from_millis(5)).await;
    append_all(&log, head..head + 30).await;
    read_all(&log, 0, head + 30).await;
    log.close().await.expect("closes");
    let log = make(dir.path()).open().await.expect("reopens");
    assert_eq!(
        log.head(),
        head + 30,
        "every acknowledged entry, and no other"
    );
    read_all(&log, 0, head + 30).await;
    log.close().await.expect("closes");
}

#[compio::test]
async fn v2_a_failed_roll_over_removes_its_file() {
    a_failed_roll_over_removes_its_file(builder).await;
}

#[compio::test]
async fn v1_a_failed_roll_over_removes_its_file() {
    a_failed_roll_over_removes_its_file(v1_builder).await;
}

/// Appends batches of three, each made before the last one is heard of,
/// until a batch fails with an error `failed` accepts. Returns the offsets
/// the next batch would have carried.
async fn append_until_a_batch_fails(log: &Log, failed: fn(&Error) -> bool) -> u64 {
    let mut next = log.next_offset();
    loop {
        let batch: Vec<_> = (next..next + 3)
            .map(|offset| log.append(offset, &entry(offset)))
            .collect();
        next += 3;
        let mut failures = 0;
        for append in batch {
            match append.await {
                Ok(_) => {}
                Err(error) => {
                    assert!(failed(&error), "the batch failed as injected: {error:?}");
                    failures += 1;
                }
            }
        }
        if failures > 0 {
            return next;
        }
        assert!(next < 10_000, "a failure came");
    }
}

/// After a batch fails with `failed`, the next offset goes back to the
/// head: appends that carry the offsets given before are refused, and none
/// of them is written at an offset other than its own.
async fn stale_offsets_are_refused_after(
    make: fn(&Path) -> LogBuilder,
    fault: Fault,
    failed: fn(&Error) -> bool,
) {
    let dir = temp_dir();
    let log = make(dir.path()).open().await.expect("opens");
    append_all(&log, 0..3).await;
    inject(&[fault]);
    let stale = append_until_a_batch_fails(&log, failed).await;
    let head = log.head();
    assert!(head < stale, "the failed batch isn't durable");
    assert_eq!(log.next_offset(), head, "the next offset is the head again");
    for wrong in [stale, head + 1] {
        let refused = log.append(wrong, &entry(wrong)).await;
        assert!(
            matches!(refused, Err(Error::OutOfOrder { offset, expected })
                if offset == wrong && expected == head),
            "{wrong} carries an offset given before the failure: {refused:?}"
        );
        assert_eq!(log.next_offset(), head, "a refusal takes no offset");
    }
    append_all(&log, head..head + 10).await;
    read_all(&log, 0, head + 10).await;
    log.close().await.expect("closes");
    let log = make(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), head + 10, "every acknowledged entry, no other");
    read_all(&log, 0, head + 10).await;
    log.close().await.expect("closes");
}

fn is_write_failed(error: &Error) -> bool {
    matches!(error, Error::WriteFailed(_))
}

fn is_disk_full(error: &Error) -> bool {
    matches!(error, Error::DiskFull)
}

#[compio::test]
async fn v2_a_failed_write_refuses_stale_offsets() {
    stale_offsets_are_refused_after(builder, Fault::Write, is_write_failed).await;
}

#[compio::test]
async fn v1_a_failed_write_refuses_stale_offsets() {
    stale_offsets_are_refused_after(v1_builder, Fault::Write, is_write_failed).await;
}

#[compio::test]
async fn v2_a_full_disk_refuses_stale_offsets() {
    stale_offsets_are_refused_after(builder, Fault::DiskFull, is_disk_full).await;
}

#[compio::test]
async fn v1_a_full_disk_refuses_stale_offsets() {
    stale_offsets_are_refused_after(v1_builder, Fault::DiskFull, is_disk_full).await;
}
