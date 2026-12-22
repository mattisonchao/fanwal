//! The power goes out at every disk operation of one log operation in turn:
//! a reset, truncates (inside a segment, at a segment's start, below the
//! first offset), a trim (with and without spare files to recycle), a
//! close, and appends that roll segments over (V1 writing its index). Each
//! time the log must reopen to the state before the operation, the state
//! after it, or one in between that loses no entry the operation keeps:
//! a truncate or reset cut short may leave a shorter log, never a hole.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use compio_sim::fs::{CrashPoint, Disk, DiskOp, OpFilter};
use fanwal::{Commit, Error, Format, Log, LogBuilder};

use common::{Settings, append_all, check_range};

/// The operation the power cut lands in.
#[derive(Clone, Copy, Debug)]
enum Op {
    Reset(u64),
    Truncate(u64),
    Trim(u64),
    Close,
    /// Appends this many entries more.
    Append(u64),
}

/// A commit offset that only matters when a V1 log is opened (a damaged
/// record past it is a write the crash cut short); its `before_trim`
/// refuses, so the log never trims itself here.
#[derive(Clone)]
struct Acked(Rc<Cell<Option<u64>>>);

impl Commit for Acked {
    async fn commit_offset(&self) -> Option<u64> {
        self.0.get()
    }

    async fn before_trim(&self, _offset: u64) -> io::Result<()> {
        Err(io::Error::other("no automatic trims in this test"))
    }
}

fn builder(settings: &Settings, dir: &Path, format: Format, acked: &Acked) -> LogBuilder {
    let builder = settings.builder(dir);
    let builder = if RECYCLE.get() {
        builder
    } else {
        builder.recycle_segments(0)
    };
    builder.format(format).sync(true).commit(acked.clone())
}

/// A log in `dir` holding `[0, entries)`, durable.
async fn prepare(settings: &Settings, dir: &Path, format: Format, entries: u64) -> (Log, Acked) {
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
    log.trim(compio_sim::rand::range(0..entries / 3))
        .await
        .expect("trims");
    acked.0.set(entries.checked_sub(1));
    (log, acked)
}

async fn run(log: &Log, op: Op) -> Result<(), Error> {
    match op {
        Op::Reset(head) => log.reset(head, 0).await,
        Op::Truncate(head) => log.truncate(head).await,
        Op::Trim(before) => log.trim(before).await,
        Op::Close => log.clone().close().await,
        Op::Append(count) => {
            let head = log.head();
            let appends: Vec<_> = (head..head + count)
                .map(|offset| log.append(&common::entry(offset)))
                .collect();
            for append in appends {
                append.await?;
            }
            Ok(())
        }
    }
}

/// Checks the reopened log against the state before `op`,
/// `[first, head)`; `done` when `op` returned `Ok` before the power went.
async fn check(log: &Log, first: u64, head: u64, op: Op, done: bool) {
    let (now_first, now_head) = (log.first_offset(), log.head());
    let what = format!(
        "[{now_first}, {now_head}) after a power cut in {op:?} (done: {done}) on [{first}, {head})"
    );
    // An emptying cut short leaves old entries only: a shorter log, from
    // the same first offset or a later one.
    let old_part = !done && now_first >= first && now_head <= head && now_first <= now_head;
    let ok = match op {
        Op::Reset(at) => (now_first == at && now_head == at) || old_part,
        Op::Truncate(at) if at <= first => (now_first == at && now_head == at) || old_part,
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

/// Cuts the power at each disk operation `op` makes on a log of `entries`
/// entries, before and after it, and checks each reopening.
async fn sweep(format: Format, recycle: bool, entries: u64, op: impl Fn(&Log) -> Op) {
    let settings = Settings::draw();
    RECYCLE.set(recycle);
    let disk = Disk::current();

    // A dry run counts the operations.
    let sweep = SWEEPS.get() + 1;
    SWEEPS.set(sweep);
    let dir = PathBuf::from(format!("/count-{sweep}"));
    let (log, _acked) = prepare(&settings, &dir, format, entries).await;
    let op = op(&log);
    let filter = || OpFilter::any().under("/");
    let before = disk.ops(&filter());
    run(&log, op).await.expect("the operation succeeds");
    let count = disk.ops(&filter()) - before;
    // Already closed after `Op::Close`.
    let _ = log.close().await;

    for nth in 1..=count + 1 {
        for point in [CrashPoint::Before, CrashPoint::After] {
            let dir = PathBuf::from(format!("/wal-{sweep}-{nth}-{point:?}"));
            let (log, acked) = prepare(&settings, &dir, format, entries).await;
            let (first, head) = (log.first_offset(), log.head());
            disk.crash_at(nth, point, OpFilter::any().under(&dir));
            let done = run(&log, op).await.is_ok() && !disk.is_crashed();
            // Let the writer and its tasks see the failure.
            common::pause(50).await;
            drop(log);
            disk.stop_failing();
            if disk.is_crashed() {
                disk.restart();
            } else {
                Disk::current().power_loss();
            }
            if let Op::Append(_) = op {
                // The appends the run saw acknowledged: at least none.
                acked.0.set(head.checked_sub(1));
            }
            let log = builder(&settings, &dir, format, &acked)
                .open()
                .await
                .unwrap_or_else(|error| {
                    panic!("{op:?}, power cut {point:?} op {nth}: reopening: {error:?}")
                });
            check(&log, first, head, op, done).await;
            log.close().await.expect("closes");
        }
    }
}

const ENTRIES: u64 = 1500;

thread_local! {
    /// Whether the sweep running keeps spare segment files.
    static RECYCLE: Cell<bool> = const { Cell::new(true) };
    /// The sweeps run so far, to give each its own directories.
    static SWEEPS: Cell<u32> = const { Cell::new(0) };
}

#[compio_sim::test]
#[ignore = "bug: see a_power_cut_in_reset_keeps_the_offsets"]
async fn power_cut_during_reset() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, |log| {
            Op::Reset(compio_sim::rand::range(0..log.head() + 100))
        })
        .await;
    }
}

#[compio_sim::test]
#[ignore = "bug: see a_power_cut_in_truncate_keeps_the_entries_below_the_new_head"]
async fn power_cut_during_truncate() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, |log| {
            Op::Truncate(compio_sim::rand::range(log.first_offset() + 1..log.head()))
        })
        .await;
    }
}

#[compio_sim::test]
#[ignore = "bug: emptying the log has the same gap as reset; see a_power_cut_in_reset_keeps_the_offsets"]
async fn power_cut_during_truncate_below_the_first_offset() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, |log| {
            log.first_offset()
                .checked_sub(1)
                .map_or(Op::Truncate(0), Op::Truncate)
        })
        .await;
    }
}

#[compio_sim::test]
async fn power_cut_during_trim() {
    for (format, recycle) in [(Format::V2, true), (Format::V2, false), (Format::V1, false)] {
        sweep(format, recycle, ENTRIES, |log| {
            Op::Trim(compio_sim::rand::range(log.first_offset()..log.head() + 1))
        })
        .await;
    }
}

#[compio_sim::test]
async fn power_cut_during_close() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, |_| Op::Close).await;
    }
}

#[compio_sim::test]
async fn power_cut_during_rollover() {
    for format in [Format::V2, Format::V1] {
        sweep(format, true, ENTRIES, |_| Op::Append(400)).await;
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
#[ignore = "bug: a power cut between reset's removals and its new segment empties the directory, and the log reopens at offset 0"]
async fn a_power_cut_in_reset_keeps_the_offsets() {
    let dir = Path::new("/wal");
    let (log, acked) = segments(dir, 2).await;
    let (first, head) = (log.first_offset(), log.head());
    let reset = head + 10;
    // Lose power right after reset makes its removals durable, before its
    // new segment exists.
    let disk = Disk::current();
    disk.crash_at(
        1,
        CrashPoint::After,
        OpFilter::any().under(dir).kinds([DiskOp::DirSync]),
    );
    assert!(
        log.reset(reset, 0).await.is_err(),
        "the power went during the reset"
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
        now == (reset, reset) || (now.0 >= first && now.1 <= head && now.0 <= now.1),
        "the log is at the reset {reset} or holds old entries of [{first}, {head}), not [{}, {})",
        now.0,
        now.1
    );
}

#[compio_sim::test]
#[ignore = "bug: truncate cuts the segment at the start of the batch holding the new head, then writes back the entries before it; a power cut in between loses them"]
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
    acked.0.set(Some(9));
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
