//! The power goes out, or the disk fails (EIO, ENOSPC), at every disk
//! operation of one log operation in turn:
//! truncates (inside a segment, at a segment's start, below the first
//! offset, which empties the log), resets in place (below, at and past the
//! head: the old log or the new empty one, never a mix), a trim (with and
//! without spare files to recycle), a close, and appends that roll segments
//! over (V1 writing its index). Each time the log must reopen to the state
//! before the operation, the state after it, or one in between that loses
//! no entry the operation keeps: a truncate cut short may leave a shorter
//! log, never a hole.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use compio_sim::fs::{CrashPoint, Disk, DiskOp, OpFilter};
use fanwal::{CommitWatch, Error, Format, Log, LogBuilder};

use common::{Settings, append_all, check_range};

/// The operation the power cut lands in.
#[derive(Clone, Copy, Debug)]
enum Op {
    Truncate(u64),
    /// A reset in place to this offset, with this V1 chain seed.
    Reset(u64, u32),
    Trim(u64),
    Close,
    /// Appends this many entries more.
    Append(u64),
}

/// The quorum commit offset a log is opened with: what must be there
/// after a fault. A damaged tail past it is a write the fault cut short.
#[derive(Clone)]
struct Acked(Rc<Cell<Option<u64>>>);

fn builder(settings: &Settings, dir: &Path, format: Format, acked: &Acked) -> LogBuilder {
    let builder = settings.builder(dir);
    let builder = if RECYCLE.get() {
        builder
    } else {
        builder.recycle_segments(0)
    };
    builder
        .format(format)
        .quorum_commit_watch(&CommitWatch::new(acked.0.get()))
}

/// A log in `dir` holding `[0, entries)`, durable.
async fn prepare(
    settings: &Settings,
    dir: &Path,
    format: Format,
    entries: u64,
    trim: u64,
) -> (Log, Acked) {
    let acked = Acked(Rc::default());
    let log = builder(settings, dir, format, &acked)
        .open()
        .await
        .expect("opens");
    let mut at = 0;
    while at < entries {
        let next = (at + compio_sim::rand::range(1..30)).min(entries);
        append_all(&log, at..next).await;
        at = next;
    }
    // Some of it trimmed, so that the first offset isn't 0.
    log.trim(trim).await.expect("trims");
    acked.0.set(entries.checked_sub(1));
    (log, acked)
}

async fn run(log: &Log, op: Op) -> Result<(), Error> {
    match op {
        Op::Truncate(head) => log.truncate(head).await,
        Op::Reset(offset, crc) => log.reset(offset, crc).await,
        Op::Trim(before) => log.trim(before).await,
        Op::Close => log.clone().close().await,
        Op::Append(count) => {
            let head = log.head();
            let appends: Vec<_> = (head..head + count)
                .map(|offset| log.append(offset, &common::entry(offset)))
                .collect();
            for append in appends {
                append.await?;
            }
            Ok(())
        }
    }
}

/// When a log is checked after a fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
    /// Still running, its operation failed: it has failed, and may show
    /// fewer entries than its disk holds until it is reopened.
    Running,
    Reopened,
}

/// Checks the log, `seen` after a fault, against the state before `op`,
/// `[first, head)`; `done` when `op` returned `Ok` before the fault. `at`
/// says where the fault came.
async fn check(log: &Log, first: u64, head: u64, op: Op, done: bool, seen: Seen, at: &str) {
    let (now_first, now_head) = (log.first_offset(), log.head());
    let what = format!(
        "[{now_first}, {now_head}) after a fault in {op:?} (done: {done}) on [{first}, {head}){at}"
    );
    // An emptying cut short leaves old entries only: a shorter log, from
    // the same first offset or a later one.
    let old_part = !done && now_first >= first && now_head <= head && now_first <= now_head;
    let ok = match op {
        // The old log or the new empty one, never a mix; still running
        // after a failure, it may show fewer old entries until it recovers.
        Op::Reset(at, _) => {
            (now_first == at && now_head == at)
                || (!done && now_first == first && now_head == head)
                || (seen == Seen::Running && old_part)
        }
        Op::Truncate(at) if at <= first => (now_first == at && now_head == at) || old_part,
        Op::Truncate(_) if seen == Seen::Running && old_part => now_first == first,
        Op::Truncate(at) => {
            now_first == first && now_head >= at && (now_head == at || !done) && now_head <= head
        }
        Op::Trim(before) => {
            now_head == head && now_first >= first && now_first <= before.max(first)
        }
        Op::Close => now_first == first && now_head == head,
        Op::Append(count) => {
            now_first == first
                && now_head <= head + count
                && (now_head == head + count || !done)
                && now_head >= head
        }
    };
    assert!(ok, "{what}");
    check_range(log, now_first, now_head).await;
}

/// What happens at the n-th disk operation.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// The power goes, before or after it.
    Cut(CrashPoint),
    /// It fails with this errno, and the disk goes on.
    Fail(i32),
}

/// Every fault, for operations that should survive each.
const FAULTS: [Fault; 4] = [
    Fault::Cut(CrashPoint::Before),
    Fault::Cut(CrashPoint::After),
    Fault::Fail(libc::EIO),
    Fault::Fail(libc::ENOSPC),
];

/// Brings each of `faults` at each disk operation `op` makes on a log of
/// `entries` entries, and checks the log (still running, after a failed
/// operation) and its reopening. `op` picks the operation from the log and
/// a number drawn once per sweep.
async fn sweep(
    format: Format,
    recycle: bool,
    entries: u64,
    faults: &[Fault],
    op: impl Fn(&Log, u64) -> Op,
) {
    let settings = Settings::draw();
    RECYCLE.set(recycle);
    let disk = Disk::current();
    let trim = compio_sim::rand::range(0..entries / 3);
    let draw = compio_sim::rand::below(u64::MAX);

    // A dry run counts the operations.
    let sweep = SWEEPS.get() + 1;
    SWEEPS.set(sweep);
    let dir = PathBuf::from(format!("/count-{sweep}"));
    let (log, _acked) = prepare(&settings, &dir, format, entries, trim).await;
    let filter = || OpFilter::any().under("/");
    let before = disk.ops(&filter());
    run(&log, op(&log, draw))
        .await
        .expect("the operation succeeds");
    let count = disk.ops(&filter()) - before;
    // Already closed after `Op::Close`.
    let _ = log.close().await;

    for nth in 1..=count + 1 {
        for fault in faults {
            let dir = PathBuf::from(format!("/wal-{sweep}-{nth}-{fault:?}"));
            let (log, acked) = prepare(&settings, &dir, format, entries, trim).await;
            let (first, head) = (log.first_offset(), log.head());
            let op = op(&log, draw);
            let filter = OpFilter::any().under(&dir);
            match *fault {
                Fault::Cut(point) => disk.crash_at(nth, point, filter),
                Fault::Fail(errno) => disk.fail_at(nth, errno, filter),
            }
            let done = run(&log, op).await.is_ok() && !disk.is_crashed();
            if format == Format::V1 {
                // The node may go back to the Go WAL from here.
                let at = format!(", {op:?}, {fault:?} at op {nth}");
                common::assert_go_wal_lists(&dir, &at);
            }
            // Let the writer and its tasks see the failure.
            common::pause(50).await;
            disk.stop_failing();
            if let Fault::Fail(_) = fault
                && !matches!(op, Op::Close)
            {
                // Still running, the log holds what the disk does.
                let at = format!(", running, {format:?}, {fault:?} at op {nth}");
                check(&log, first, head, op, done, Seen::Running, &at).await;
                // The disk is back: once the longest wait is over, the log
                // recovers (a trim finishes a failed truncate first) and
                // takes appends again, and reopening finds just that.
                compio::time::sleep(std::time::Duration::from_millis(1100)).await;
                log.trim(log.first_offset())
                    .await
                    .unwrap_or_else(|error| panic!("recovers{at}: {error:?}"));
                let now = log.head();
                append_all(&log, now..now + 3).await;
                let kept = (log.first_offset(), log.head());
                check_range(&log, kept.0, kept.1).await;
                log.close().await.expect("closes");
                acked.0.set(kept.1.checked_sub(1));
                let log = builder(&settings, &dir, format, &acked)
                    .open()
                    .await
                    .unwrap_or_else(|error| panic!("reopening{at}: {error:?}"));
                assert_eq!(
                    (log.first_offset(), log.head()),
                    kept,
                    "every acknowledged entry, and no other{at}"
                );
                check_range(&log, kept.0, kept.1).await;
                log.close().await.expect("closes");
                continue;
            }
            drop(log);
            match fault {
                Fault::Cut(_) if disk.is_crashed() => disk.restart(),
                Fault::Cut(_) => disk.power_loss(),
                Fault::Fail(_) => {}
            }
            if let Op::Append(_) = op {
                // The appends the run saw acknowledged: at least none.
                acked.0.set(head.checked_sub(1));
            }
            if let Op::Reset(at, _) = op {
                // A reset never drops committed entries either.
                acked.0.set(acked.0.get().min(at.checked_sub(1)));
            }
            if let Op::Truncate(at) = op {
                // A truncate never cuts committed entries: the quorum is
                // below its new head.
                acked.0.set(acked.0.get().min(at.checked_sub(1)));
            }
            let log = builder(&settings, &dir, format, &acked)
                .open()
                .await
                .unwrap_or_else(|error| {
                    panic!("{op:?}, {fault:?} at op {nth}: reopening: {error:?}")
                });
            let at = format!(", reopened, {format:?}, {fault:?} at op {nth}");
            check(&log, first, head, op, done, Seen::Reopened, &at).await;
            log.close().await.expect("closes");
        }
    }
}

const ENTRIES: u64 = 700;

thread_local! {
    /// Whether the sweep running keeps spare segment files.
    static RECYCLE: Cell<bool> = const { Cell::new(true) };
    /// The sweeps run so far, to give each its own directories.
    static SWEEPS: Cell<u32> = const { Cell::new(0) };
}

#[compio_sim::test]
async fn power_cut_during_truncate() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, &FAULTS, |log, draw| {
            let first = log.first_offset();
            Op::Truncate(first + 1 + draw % (log.head() - first - 1))
        })
        .await;
    }
}

#[compio_sim::test]
async fn power_cut_during_truncate_below_the_first_offset() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, &FAULTS, |log, _| {
            log.first_offset()
                .checked_sub(1)
                .map_or(Op::Truncate(0), Op::Truncate)
        })
        .await;
    }
}

#[compio_sim::test]
async fn power_cut_during_reset() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, &FAULTS, |log, draw| {
            let (first, head) = (log.first_offset(), log.head());
            let crc = u32::try_from(draw >> 32).expect("32 bits");
            // Below the first offset, inside the log, at the head, past it.
            let offset = match draw % 4 {
                0 => first.saturating_sub(1 + draw % 50),
                1 => first + draw % (head - first),
                2 => head,
                _ => head + 1 + draw % 1000,
            };
            Op::Reset(offset, crc)
        })
        .await;
    }
}

#[compio_sim::test]
async fn power_cut_during_trim() {
    for (format, recycle) in [(Format::V2, true), (Format::V2, false), (Format::V1, false)] {
        sweep(format, recycle, ENTRIES, &FAULTS, |log, draw| {
            let first = log.first_offset();
            Op::Trim(first + draw % (log.head() - first + 1))
        })
        .await;
    }
}

#[compio_sim::test]
async fn power_cut_during_close() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, &FAULTS, |_, _| Op::Close).await;
    }
}

#[compio_sim::test]
async fn power_cut_during_rollover() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, &FAULTS, |_, _| Op::Append(400)).await;
    }
}

/// A log of `segments` V2 segments or more after its first one is
/// trimmed, durable so that the first offset isn't 0.
async fn segments(dir: &Path, segments: usize) -> (Log, Acked) {
    let settings = Settings::draw();
    let acked = Acked(Rc::default());
    let log = builder(&settings, dir, Format::V2, &acked)
        .open()
        .await
        .expect("opens");
    let mut head = 0;
    while common::segment_files(dir).await.0 < segments + 2 {
        append_all(&log, head..head + 20).await;
        head += 20;
    }
    let second: u64 = common::file_names(dir).await[1]
        .trim_end_matches(".seg")
        .parse()
        .expect("a segment name");
    log.trim(second).await.expect("trims");
    assert_eq!(log.first_offset(), second, "the first segment is trimmed");
    (log, acked)
}

#[compio_sim::test]
async fn a_power_cut_while_truncate_removes_segments_leaves_no_hole() {
    let dir = Path::new("/wal");
    let (log, acked) = segments(dir, 3).await;
    let (first, head) = (log.first_offset(), log.head());
    // Lose power right after the truncate removes the first segment after
    // the one it cuts: the removals that follow are lost.
    let disk = Disk::current();
    disk.crash_at(
        1,
        CrashPoint::After,
        OpFilter::any().under(dir).kinds([DiskOp::Unlink]),
    );
    let truncated = log.truncate(first + 1).await;
    assert!(truncated.is_err(), "the power went during the truncate");
    drop(log);
    disk.stop_failing();
    disk.restart();

    let log = builder(&Settings::draw(), dir, Format::V2, &acked)
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.first_offset(), first, "the first offset stays");
    assert!(log.head() <= head, "the truncate added nothing");
    check_range(&log, first, log.head()).await;
}

#[compio_sim::test]
async fn a_power_cut_emptying_the_log_keeps_the_offsets() {
    let dir = Path::new("/wal");
    let (log, acked) = segments(dir, 2).await;
    let (first, head) = (log.first_offset(), log.head());
    let empty = first;
    // Lose power right after the truncate makes its new segment durable,
    // before the old ones are gone.
    let disk = Disk::current();
    disk.crash_at(
        1,
        CrashPoint::After,
        OpFilter::any().under(dir).kinds([DiskOp::DirSync]),
    );
    assert!(
        log.truncate(empty).await.is_err(),
        "the power went during the truncate"
    );
    drop(log);
    disk.stop_failing();
    disk.restart();

    let log = builder(&Settings::draw(), dir, Format::V2, &acked)
        .open()
        .await
        .expect("reopens");
    let now = (log.first_offset(), log.head());
    assert!(
        now == (empty, empty) || (now.0 >= first && now.1 <= head && now.0 <= now.1),
        "the log is empty at {empty} or holds old entries of [{first}, {head}), not [{}, {})",
        now.0,
        now.1
    );
}

#[compio_sim::test]
async fn a_power_cut_in_truncate_keeps_the_entries_below_the_new_head() {
    let dir = Path::new("/wal");
    let acked = Acked(Rc::default());
    let settings = Settings::draw();
    let log = builder(&settings, dir, Format::V2, &acked)
        .open()
        .await
        .expect("opens");
    // One batch of ten entries; the truncate keeps its first five.
    append_all(&log, 0..10).await;
    // Committed: the entries the truncate keeps.
    acked.0.set(Some(4));
    let disk = Disk::current();
    disk.crash_at(
        1,
        CrashPoint::After,
        OpFilter::any().under(dir).kinds([DiskOp::Write]),
    );
    assert!(
        log.truncate(5).await.is_err(),
        "the power went during the truncate"
    );
    drop(log);
    disk.stop_failing();
    disk.restart();

    let log = builder(&settings, dir, Format::V2, &acked)
        .open()
        .await
        .expect("reopens");
    assert!(
        log.head() >= 5,
        "entries 0..5 were acknowledged and the truncate keeps them, but the head is {}",
        log.head()
    );
    check_range(&log, 0, log.head()).await;
}

/// Disk errors only, for the operations whose power cuts hit known bugs.
const ERRORS: [Fault; 2] = [Fault::Fail(libc::EIO), Fault::Fail(libc::ENOSPC)];

#[compio_sim::test]
async fn disk_error_during_truncate() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, &ERRORS, |log, draw| {
            let first = log.first_offset();
            Op::Truncate(first + 1 + draw % (log.head() - first - 1))
        })
        .await;
    }
}

#[compio_sim::test]
async fn disk_error_during_truncate_below_the_first_offset() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, &ERRORS, |log, _| {
            log.first_offset()
                .checked_sub(1)
                .map_or(Op::Truncate(0), Op::Truncate)
        })
        .await;
    }
}

#[compio_sim::test]
async fn a_truncate_whose_removal_fails_keeps_the_segment_readable() {
    let dir = Path::new("/wal");
    let (log, _acked) = segments(dir, 3).await;
    let (first, head) = (log.first_offset(), log.head());
    // The truncate's first removal, of the newest segment, fails, and so
    // does the one when it is done again at once.
    let disk = Disk::current();
    for nth in 1..=2 {
        disk.fail_at(
            nth,
            libc::EIO,
            OpFilter::any().under(dir).kinds([DiskOp::Unlink]),
        );
    }
    assert!(
        matches!(log.truncate(first + 1).await, Err(Error::WriteFailed(_))),
        "the removal failed"
    );
    assert_eq!(log.head(), head, "the truncate didn't happen yet");
    // The log holds every segment the disk does: its entries still read.
    check_range(&log, first, head).await;
    // Once the disk is back, the recovery finishes the truncate.
    disk.stop_failing();
    compio::time::sleep(std::time::Duration::from_secs(1)).await;
    log.truncate(first + 1).await.expect("truncates");
    assert_eq!(log.head(), first + 1, "the truncate is done");
    check_range(&log, first, first + 1).await;
    append_all(&log, first + 1..first + 20).await;
    check_range(&log, first, first + 20).await;
}

#[compio_sim::test]
async fn a_crash_opening_an_empty_v1_log_as_v2_keeps_its_head() {
    let settings = Settings::draw();
    let disk = Disk::current();
    for nth in 1..40 {
        for point in [CrashPoint::Before, CrashPoint::After] {
            let dir = PathBuf::from(format!("/wal-{nth}-{point:?}"));
            let acked = Acked(Rc::default());
            // Empty, at 50: the segment being written holds no entry.
            let log = builder(&settings, &dir, Format::V1, &acked)
                .initial_offset(50)
                .open()
                .await
                .expect("opens");
            log.close().await.expect("closes");

            // Opening it as V2 loses power at its n-th disk operation.
            disk.crash_at(nth, point, OpFilter::any().under(&dir));
            let opened = builder(&settings, &dir, Format::V2, &acked).open().await;
            disk.stop_failing();
            if disk.is_crashed() {
                drop(opened);
                disk.restart();
            } else {
                // Opened before the power went: lose it now.
                drop(opened);
                disk.power_loss();
            }
            let log = builder(&settings, &dir, Format::V2, &acked)
                .open()
                .await
                .expect("reopens");
            assert_eq!(
                log.head(),
                50,
                "the empty log keeps its head, power cut {point:?} op {nth}"
            );
            log.close().await.expect("closes");
        }
    }
}

/// Opening a new log at an offset loses power at each of its disk
/// operations: once `open` returned, the log is there at that offset, and
/// before, there is no log or the new one; never a log at another offset.
#[compio_sim::test]
async fn a_crash_creating_a_log_at_an_offset_keeps_the_offset() {
    let settings = Settings::draw();
    let disk = Disk::current();
    for format in [Format::V2, Format::V1] {
        for nth in 1..20 {
            for point in [CrashPoint::Before, CrashPoint::After] {
                let dir = PathBuf::from(format!("/new-{format:?}-{nth}-{point:?}"));
                let acked = Acked(Rc::default());
                disk.crash_at(nth, point, OpFilter::any().under(&dir));
                let opened = builder(&settings, &dir, format, &acked)
                    .initial_offset(70)
                    .open()
                    .await;
                disk.stop_failing();
                let created = opened.is_ok() && !disk.is_crashed();
                drop(opened);
                if disk.is_crashed() {
                    disk.restart();
                } else {
                    disk.power_loss();
                }
                // Another initial offset: an existing log ignores it.
                let log = builder(&settings, &dir, format, &acked)
                    .initial_offset(5)
                    .open()
                    .await
                    .expect("reopens");
                let head = (log.first_offset(), log.head());
                assert!(
                    head == (70, 70) || (!created && head == (5, 5)),
                    "{format:?}, power cut {point:?} op {nth}, opened: {created}: {head:?}"
                );
                log.close().await.expect("closes");
            }
        }
    }
}
