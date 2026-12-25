//! A log given an applied watch trims itself: once the applied offset
//! passes a sealed segment, while appends, cursors and truncates go on, and
//! while the disk fails. Closing stops the trimmer.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::path::Path;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::{CommitWatch, Error, Format, Log};

use common::{Appender, Settings, SimHooks, check_live, check_range, pause};

const DIR: &str = "/wal";

/// Reads from `from` until the log closes, checking each entry; a cursor
/// left behind by a trim starts again from the first offset.
async fn follow(log: Log, from: u64) {
    let mut cursor = match log.cursor(from) {
        Ok(cursor) => cursor,
        Err(_) => return,
    };
    let mut expected = from;
    loop {
        match cursor.next().await {
            Ok(Some(entry)) => {
                assert_eq!(entry.offset(), expected, "in order");
                assert!(*entry == *common::entry(expected), "entry {expected}");
                expected += 1;
            }
            Ok(None) => return,
            Err(Error::Trimmed { first }) => {
                assert!(first > expected, "trimmed past the cursor");
                match log.cursor(first) {
                    Ok(next) => cursor = next,
                    Err(Error::Closed) => return,
                    Err(Error::Trimmed { .. }) => {
                        cursor = match log.cursor(log.first_offset()) {
                            Ok(next) => next,
                            Err(_) => return,
                        };
                        expected = log.first_offset();
                        continue;
                    }
                    Err(other) => panic!("reopening the cursor: {other:?}"),
                }
                expected = first;
            }
            Err(Error::Closed) => return,
            Err(other) => panic!("reading {expected}: {other:?}"),
        }
        pause(2).await;
    }
}

/// Appends with the applied offset lagging behind the acknowledged ones,
/// while cursors read; the log keeps only what isn't applied, plus the
/// sealed segment the applied offset is still in and the one being
/// written. Once everything is applied, every sealed segment goes, with no
/// seal needed.
async fn trims_follow_the_applied_offset(format: Format) {
    let settings = Settings::draw();
    let applied = CommitWatch::new(None);
    let hooks = SimHooks::new(&applied, 20, 0.1);
    let (before_trims, failures) = (hooks.before_trims.clone(), hooks.failures.clone());
    let log = settings
        .builder(Path::new(DIR))
        .format(format)
        .commit_watch(&applied)
        .hooks(hooks)
        .open()
        .await
        .expect("opens");
    let readers: Vec<_> = (0..compio_sim::rand::range(0..4))
        .map(|_| compio::runtime::spawn(follow(log.clone(), 0)))
        .collect();
    let appender = Appender::new(&log);
    for _ in 0..compio_sim::rand::range(50..150) {
        let pending: Vec<_> = (0..compio_sim::rand::range(1..20))
            .map(|_| appender.append())
            .collect();
        let mut acked = None;
        for append in pending {
            acked = Some(append.await.expect("appends succeed").offset);
        }
        // The application applies some of what was acknowledged.
        if let Some(acked) = acked
            && compio_sim::rand::chance(0.5)
        {
            let lag = compio_sim::rand::range(0..200);
            applied.set(acked.saturating_sub(lag));
        }
        assert!(
            applied
                .get()
                .is_none_or(|applied| log.first_offset() <= applied + 1),
            "nothing past the applied offset is trimmed"
        );
        pause(5).await;
    }
    check_live(&log).await;
    applied.set(log.head() - 1);
    let mut files = 0;
    for _ in 0..100 {
        let (segments, _) = common::segment_files(Path::new(DIR)).await;
        let v1 = common::file_names(Path::new(DIR))
            .await
            .iter()
            .filter(|name| name.ends_with(".txnx"))
            .count();
        files = segments + v1;
        if files == 1 {
            break;
        }
        // A failed hook waits for the next move: one more entry, applied.
        log.append(log.next_offset(), &common::entry(log.head()))
            .await
            .expect("appends");
        applied.set(log.head() - 1);
        compio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        files, 1,
        "everything applied: only the segment being written stays"
    );
    if before_trims.get() > failures.get() {
        assert!(log.first_offset() > 0, "a hook succeeded, so a trim ran");
    }
    log.clone().close().await.expect("closes");
    let (first, head) = (log.first_offset(), log.head());
    for reader in readers {
        reader.await.expect("a reader finishes");
    }
    let log = settings
        .builder(Path::new(DIR))
        .format(format)
        .open()
        .await
        .expect("reopens");
    assert_eq!(
        (log.first_offset(), log.head()),
        (first, head),
        "the trims are on disk"
    );
    check_range(&log, first, head).await;
}

#[compio_sim::test]
async fn trims_follow_the_applied_offset_in_v2() {
    trims_follow_the_applied_offset(Format::V2).await;
}

#[compio_sim::test]
async fn trims_follow_the_applied_offset_in_v1() {
    trims_follow_the_applied_offset(Format::V1).await;
}

/// Truncates race automatic trims: the trimmer looks again after each, and
/// what is left reads back. The quorum is the applied offset, so a
/// truncate never cuts what was applied.
#[compio_sim::test]
async fn truncates_race_automatic_trims() {
    let settings = Settings::draw();
    let applied = CommitWatch::new(None);
    let quorum = CommitWatch::new(None);
    let log = settings
        .builder(Path::new(DIR))
        .commit_watch(&applied)
        .quorum_commit_watch(&quorum)
        .open()
        .await
        .expect("opens");
    for _ in 0..compio_sim::rand::range(20..60) {
        let appender = Appender::new(&log);
        let pending: Vec<_> = (0..compio_sim::rand::range(1..40))
            .map(|_| appender.append())
            .collect();
        for append in pending {
            append.await.expect("appends succeed");
        }
        if compio_sim::rand::chance(0.5) {
            let low = quorum.get().map_or(0, |quorum| quorum + 1);
            let offset = compio_sim::rand::range(low.min(log.head() - 1)..log.head());
            quorum.set(offset);
            applied.set(offset);
        }
        pause(compio_sim::rand::range(1..40)).await;
        if compio_sim::rand::chance(0.3) {
            let low = quorum.get().map_or(log.first_offset(), |quorum| quorum + 1);
            let to = compio_sim::rand::range(low..log.head() + 1);
            log.truncate(to).await.expect("truncates");
        }
        check_live(&log).await;
    }
    log.clone().close().await.expect("closes");
    let (first, head) = (log.first_offset(), log.head());
    drop(log);
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("reopens");
    assert_eq!(
        (log.first_offset(), log.head()),
        (first, head),
        "what was left is on disk"
    );
    check_range(&log, first, head).await;
}

/// Removing a trimmed segment file fails during an automatic trim: appends
/// go on, and reopening finds every acknowledged entry.
#[compio_sim::test]
async fn disk_errors_during_automatic_trims_keep_the_log_running() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let applied = CommitWatch::new(None);
    // No spares: a trim removes its files, and nothing else does.
    let log = settings
        .builder(dir)
        .recycle_segments(0)
        .commit_watch(&applied)
        .open()
        .await
        .expect("opens");
    Disk::current().fail_at(
        compio_sim::rand::range(1..6),
        libc::EIO,
        OpFilter::any().under(dir).kinds([DiskOp::Unlink]),
    );
    let appender = Appender::new(&log);
    for _ in 0..compio_sim::rand::range(50..120) {
        let pending: Vec<_> = (0..compio_sim::rand::range(1..20))
            .map(|_| appender.append())
            .collect();
        for append in pending {
            let offset = append
                .await
                .expect("a failed trim doesn't fail appends")
                .offset;
            applied.set(offset);
        }
        pause(5).await;
    }
    let head = log.head();
    // Closing stops the trimmer and waits for a trim the writer is running.
    log.close().await.expect("closes");
    Disk::current().stop_failing();

    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(log.head(), head, "every acknowledged entry is there");
    check_range(&log, log.first_offset(), head).await;
    log.close().await.expect("closes");
}

/// Every operation on the log's directory so far.
fn disk_ops() -> u64 {
    Disk::current().ops(&OpFilter::any().under(DIR))
}

#[compio_sim::test]
async fn close_and_delete_stop_the_trimmer_and_let_go_of_watch_and_hooks() {
    let settings = Settings::draw();
    let applied = CommitWatch::new(None);
    let hooks = SimHooks::new(&applied, compio_sim::rand::range(1..80), 0.0);
    let calls = hooks.before_trims.clone();
    let log = settings
        .builder(Path::new(DIR))
        .commit_watch(&applied)
        .hooks(hooks)
        .open()
        .await
        .expect("opens");
    // Appends go on, from a task of their own, until the log ends: the
    // last of them may roll a segment over while it closes. Everything
    // acknowledged is applied.
    let appending = compio::runtime::spawn({
        let appender = Appender::new(&log);
        let applied = applied.clone();
        async move {
            loop {
                let pending: Vec<_> = (0..compio_sim::rand::range(1..30))
                    .map(|_| appender.append())
                    .collect();
                for append in pending {
                    match append.await {
                        Ok(meta) => applied.set(meta.offset),
                        Err(_) => return,
                    }
                }
                pause(3).await;
            }
        }
    });
    while log.first_offset() == 0 {
        pause(5).await;
    }
    pause(compio_sim::rand::range(1..100)).await;
    let other = log.clone();
    let delete = compio_sim::rand::chance(0.5);
    if delete {
        log.delete().await.expect("deletes");
    } else {
        log.close().await.expect("closes");
    }
    assert_eq!(
        std::rc::Rc::strong_count(&calls),
        1,
        "the log dropped its hooks, though a handle lives"
    );
    let ops = disk_ops();
    appending.await.expect("the appends end");
    applied.set(u64::MAX - 1);
    pause(200).await;
    assert_eq!(disk_ops(), ops, "nothing touches the directory after");
    if delete {
        assert!(!common::exists(Path::new(DIR)).await, "deleted");
    }
    let next = settings
        .builder(Path::new("/other"))
        .commit_watch(&applied)
        .open()
        .await
        .expect("the watch is free, though a handle lives");
    next.close().await.expect("closes");
    drop(other);
}

#[compio_sim::test]
async fn a_roll_over_while_closing_starts_no_trim() {
    let settings = Settings::draw();
    let applied = CommitWatch::new(Some(u64::MAX - 1));
    let log = settings
        .builder(Path::new(DIR))
        .commit_watch(&applied)
        .open()
        .await
        .expect("opens");
    // More than a segment in the open batch: close writes it all, and
    // rolls over doing so.
    let appender = Appender::new(&log);
    let mut appends = Vec::new();
    let mut bytes = 0;
    while bytes < 3 * settings.segment_size() {
        bytes += common::entry(log.next_offset()).len() as u64;
        appends.push(appender.append());
    }
    let count = appends.len() as u64;
    let first = log.first_offset();
    log.clone().close().await.expect("closes");
    for append in appends {
        append.await.expect("close wrote it");
    }
    pause(100).await;
    assert_eq!(log.first_offset(), first, "nothing was trimmed");
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), count, "everything close wrote is there");
    log.close().await.expect("closes");
}
