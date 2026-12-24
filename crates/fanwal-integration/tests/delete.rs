//! Deleting a log: `Log::delete` and `fanwal::remove`. The power goes out,
//! or the disk fails, at every disk operation of a delete in turn, from
//! before the rename to the last file removed; then the log is opened, or
//! removed, or (after a failure) deleted again. A delete is atomic: the log
//! opens whole or empty, never with a hole, and whatever finishes the
//! delete leaves nothing behind it.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::path::{Path, PathBuf};

use compio_sim::fs::{CrashPoint, Disk, DiskOp, OpFilter};
use fanwal::{Format, Log};

use common::{Settings, append_all, check_range, file_names};

/// What happens at the n-th disk operation of the delete.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// The power goes, before or after it.
    Cut(CrashPoint),
    /// It fails with EIO, and the disk goes on.
    Fail,
}

const FAULTS: [Fault; 3] = [
    Fault::Cut(CrashPoint::Before),
    Fault::Cut(CrashPoint::After),
    Fault::Fail,
];

/// How the delete is finished, or the log looked at, after the fault.
#[derive(Clone, Copy, Debug)]
enum Then {
    Open,
    Remove,
    /// Delete again through another handle; only after a delete that
    /// failed, when the log was never dropped.
    DeleteAgain,
}

thread_local! {
    /// The sweeps run so far, to give each its own directories.
    static SWEEPS: Cell<u32> = const { Cell::new(0) };
}

/// A log in `dir` holding `[first, head)` for some `first` and `head`.
async fn prepare(settings: &Settings, dir: &Path, format: Format, entries: u64) -> Log {
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..entries).await;
    log.trim(entries / 3).await.expect("trims");
    log
}

/// The names in `parent` that a delete of `name` leaves.
async fn leftovers(parent: &Path, name: &str) -> Vec<String> {
    let prefix = format!("{name}.deleting-");
    file_names(parent)
        .await
        .into_iter()
        .filter(|entry| entry.starts_with(&prefix))
        .collect()
}

/// Opens `dir` and checks that it holds the whole log `[first, head)`, or,
/// when `gone` or else possibly, nothing.
async fn check_open(
    settings: &Settings,
    dir: &Path,
    format: Format,
    (first, head): (u64, u64),
    gone: bool,
    at: &str,
) {
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .unwrap_or_else(|error| panic!("opens{at}: {error:?}"));
    let (now_first, now_head) = (log.first_offset(), log.head());
    let empty = now_first == 0 && now_head == 0;
    let whole = now_first == first && now_head == head;
    assert!(
        empty || (whole && !gone),
        "[{now_first}, {now_head}) of [{first}, {head}){at}"
    );
    if whole {
        check_range(&log, first, head).await;
    } else {
        // A new log works.
        append_all(&log, 0..5).await;
        check_range(&log, 0, 5).await;
    }
    log.close().await.expect("closes");
    let parent = dir.parent().expect("a parent");
    assert!(
        leftovers(parent, "wal").await.is_empty(),
        "open leaves nothing of the delete{at}"
    );
}

/// Deletes the log in `dir`: with `remove`, closed, through `fanwal::remove`.
async fn delete(log: Log, dir: &Path, remove: bool) -> Result<(), fanwal::Error> {
    if remove {
        drop(log);
        fanwal::remove(dir).await
    } else {
        log.delete().await
    }
}

/// Brings each fault at each disk operation of a delete (or of `remove`,
/// when `remove`) of a log, and finishes or looks at it each way.
async fn sweep(remove: bool) {
    let settings = Settings::draw();
    let format = if compio_sim::rand::chance(0.5) {
        Format::V1
    } else {
        Format::V2
    };
    let entries = compio_sim::rand::range(1..400);
    let disk = Disk::current();
    let sweep = SWEEPS.get() + 1;
    SWEEPS.set(sweep);

    // A dry run counts the operations.
    let parent = PathBuf::from(format!("/count-{sweep}"));
    let dir = parent.join("wal");
    let log = prepare(&settings, &dir, format, entries).await;
    let filter = || OpFilter::any().under(&parent);
    if remove {
        log.clone().close().await.expect("closes");
    }
    let before = disk.ops(&filter());
    delete(log, &dir, remove).await.expect("deletes");
    let count = disk.ops(&filter()) - before;
    assert!(file_names(&parent).await.is_empty(), "nothing is left");

    for nth in 1..=count + 1 {
        for fault in FAULTS {
            let parent = PathBuf::from(format!("/run-{sweep}-{nth}-{fault:?}"));
            let dir = parent.join("wal");
            let log = prepare(&settings, &dir, format, entries).await;
            let (first, head) = (log.first_offset(), log.head());
            let other = log.clone();
            if remove {
                log.clone().close().await.expect("closes");
            }
            let filter = OpFilter::any().under(&parent);
            match fault {
                Fault::Cut(point) => disk.crash_at(nth, point, filter),
                Fault::Fail => disk.fail_at(nth, libc::EIO, filter),
            }
            let done = delete(log, &dir, remove).await.is_ok() && !disk.is_crashed();
            common::pause(50).await;
            disk.stop_failing();
            let then = match (fault, compio_sim::rand::below(3)) {
                (_, 0) => Then::Open,
                (_, 1) => Then::Remove,
                (Fault::Fail, _) if !remove => Then::DeleteAgain,
                (Fault::Fail, _) => Then::Remove,
                (Fault::Cut(_), _) => Then::Open,
            };
            let at = format!(
                " after {fault:?} at op {nth} of {count} of a {}, then {then:?} ({format:?}, done: {done})",
                if remove { "remove" } else { "delete" }
            );
            if let Then::DeleteAgain = then {
                other
                    .delete()
                    .await
                    .unwrap_or_else(|error| panic!("deletes again{at}: {error:?}"));
            } else {
                drop(other);
            }
            match fault {
                Fault::Cut(_) if disk.is_crashed() => disk.restart(),
                Fault::Cut(_) => disk.power_loss(),
                Fault::Fail => {}
            }
            match then {
                Then::Open => check_open(&settings, &dir, format, (first, head), done, &at).await,
                Then::Remove => {
                    fanwal::remove(&dir)
                        .await
                        .unwrap_or_else(|error| panic!("removes{at}: {error:?}"));
                    assert!(
                        file_names(&parent).await.is_empty(),
                        "remove leaves nothing{at}"
                    );
                }
                Then::DeleteAgain => {
                    assert!(
                        file_names(&parent).await.is_empty(),
                        "the second delete leaves nothing{at}"
                    );
                }
            }
        }
    }
}

#[compio_sim::test]
async fn a_fault_at_each_step_of_delete_leaves_the_whole_log_or_none() {
    sweep(false).await;
}

#[compio_sim::test]
async fn a_fault_at_each_step_of_remove_leaves_the_whole_log_or_none() {
    sweep(true).await;
}

#[compio_sim::test]
async fn delete_then_open_starts_a_new_empty_log() {
    let settings = Settings::draw();
    let dir = Path::new("/data/wal");
    for round in 0..compio_sim::rand::range(1..4) {
        let log = settings.builder(dir).open().await.expect("opens");
        assert_eq!(
            (log.first_offset(), log.head()),
            (0, 0),
            "round {round} starts empty"
        );
        let entries = compio_sim::rand::range(1..300);
        append_all(&log, 0..entries).await;
        check_range(&log, 0, entries).await;
        log.delete().await.expect("deletes");
        assert!(
            file_names(Path::new("/data")).await.is_empty(),
            "nothing is left"
        );
    }
}

#[compio_sim::test]
async fn a_failed_removal_is_finished_later() {
    let settings = Settings::draw();
    let parent = Path::new("/data");
    let dir = parent.join("wal");
    let log = settings.builder(&dir).open().await.expect("opens");
    append_all(&log, 0..compio_sim::rand::range(1..300)).await;
    let other = log.clone();
    let disk = Disk::current();
    // The first removal of a file fails: after the rename, before the
    // directory is gone.
    disk.fail_at(
        1,
        libc::EIO,
        OpFilter::any()
            .under(parent.join("wal.deleting-0"))
            .kinds([DiskOp::Unlink]),
    );
    let error = log.delete().await.expect_err("the removal fails");
    assert!(matches!(error, fanwal::Error::Io(_)), "{error:?}");
    disk.stop_failing();
    assert!(
        !common::exists(&dir).await,
        "the log was renamed away first"
    );
    assert_eq!(
        leftovers(parent, "wal").await.len(),
        1,
        "its files wait under the new name"
    );
    match compio_sim::rand::below(3) {
        0 => other.delete().await.expect("a second delete finishes it"),
        1 => {
            drop(other);
            fanwal::remove(&dir).await.expect("remove finishes it");
        }
        _ => {
            drop(other);
            let log = settings.builder(&dir).open().await.expect("opens");
            assert_eq!(log.head(), 0, "open starts a new log");
            log.delete().await.expect("deletes");
        }
    }
    assert!(file_names(parent).await.is_empty(), "nothing is left");
}
