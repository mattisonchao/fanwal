//! A log given a `Commit` trims itself each time a segment is sealed: up to
//! the commit offset, after the application's hook, while appends, cursors,
//! truncates and resets go on, and while the disk fails.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::{Error, Format, Log};

use common::{Appender, Settings, SimCommit, check_range, pause};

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

/// Reads the log from its first offset to its head, checking each entry,
/// while automatic trims may run: a cursor they leave behind starts again
/// from the new first offset.
async fn check_live(log: &Log) {
    let head = log.head();
    let mut expected = log.first_offset();
    let mut cursor = log.cursor(expected).expect("a cursor at the first offset");
    while expected < head {
        match cursor.next().await {
            Ok(Some(entry)) => {
                assert_eq!(entry.offset(), expected, "in order");
                assert!(*entry == *common::entry(expected), "entry {expected}");
                expected += 1;
            }
            Err(Error::Trimmed { first }) => {
                assert!(first > expected, "trimmed past the cursor");
                expected = first;
                cursor = log.cursor(first).expect("a cursor at the new first offset");
            }
            other => panic!("reading {expected}: {other:?}"),
        }
    }
}

/// Appends with the commit offset lagging behind the acknowledged ones,
/// while cursors read; the log keeps only what isn't committed, plus the
/// sealed segment the commit offset is still in and the one being written.
async fn trims_follow_the_commit_offset(format: Format) {
    let settings = Settings::draw();
    let committed = Rc::new(Cell::new(None::<u64>));
    let commit = {
        let committed = committed.clone();
        SimCommit::new(move || committed.get(), 20, 0.1)
    };
    let (hooks, failures) = commit.counts();
    let log = settings
        .builder(Path::new(DIR))
        .format(format)
        .commit(commit)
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
        // The application commits some of what was acknowledged.
        if let Some(acked) = acked
            && compio_sim::rand::chance(0.5)
        {
            let lag = compio_sim::rand::range(0..200);
            let offset = acked.saturating_sub(lag);
            if committed.get().is_none_or(|old| offset > old) {
                committed.set(Some(offset));
            }
        }
        assert!(
            committed
                .get()
                .is_none_or(|committed| log.first_offset() <= committed + 1),
            "nothing past the commit offset is trimmed"
        );
        pause(5).await;
    }
    check_live(&log).await;
    // One trim is in flight at a time: a hook that succeeded and was not
    // the last one had its trim run before the next hook started.
    if hooks.get() >= failures.get() + 2 {
        assert!(log.first_offset() > 0, "a hook succeeded, so a trim ran");
    }
    // A trim queued before the close runs before it: read the log after.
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
async fn trims_follow_the_commit_offset_in_v2() {
    trims_follow_the_commit_offset(Format::V2).await;
}

#[compio_sim::test]
async fn trims_follow_the_commit_offset_in_v1() {
    trims_follow_the_commit_offset(Format::V1).await;
}

/// Truncates and resets race automatic trims whose hooks are slow: a trim
/// computed before one of them is skipped, and what is left reads back.
#[compio_sim::test]
async fn truncates_and_resets_race_automatic_trims() {
    let settings = Settings::draw();
    let committed = Rc::new(Cell::new(None::<u64>));
    let commit = {
        let committed = committed.clone();
        SimCommit::new(move || committed.get(), 40, 0.0)
    };
    let log = settings
        .builder(Path::new(DIR))
        .commit(commit)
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
        // Only ever forward, as an application's commit offset goes.
        let head = log.head();
        if committed.get().is_none_or(|old| head > old + 1) {
            committed.set(Some(head - 1));
        }
        pause(compio_sim::rand::range(1..40)).await;
        match compio_sim::rand::range(0..4) {
            0 => {
                let to = compio_sim::rand::range(log.first_offset()..log.head() + 1);
                log.truncate(to).await.expect("truncates");
            }
            1 => {
                let to = log.head() + compio_sim::rand::range(0..100);
                log.reset(to, 0).await.expect("resets");
            }
            _ => {}
        }
        check_live(&log).await;
    }
    // A trim queued before the close runs before it: read the log after.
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
    let acked = Rc::new(Cell::new(None::<u64>));
    let commit = {
        let acked = acked.clone();
        SimCommit::new(move || acked.get(), 10, 0.0)
    };
    // No spares: a trim removes its files, and nothing else does.
    let log = settings
        .builder(dir)
        .recycle_segments(0)
        .commit(commit)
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
            acked.set(Some(offset));
        }
        pause(5).await;
    }
    let head = log.head();
    // Closing waits for a trim the writer is running; a dropped log could
    // still be removing files while the next one opens.
    log.close().await.expect("closes");
    Disk::current().stop_failing();

    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(log.head(), head, "every acknowledged entry is there");
    check_range(&log, log.first_offset(), head).await;
    log.close().await.expect("closes");
}

/// What a [`Watched`] commit saw: calls in progress, and whether the log
/// was closed (or deleted) already.
#[derive(Default)]
struct Watch {
    in_call: Cell<u32>,
    calls: Cell<u32>,
    ended: Cell<bool>,
    hook_ms: Cell<u64>,
}

/// A `Commit` that commits everything, slowly, and checks that the log
/// never calls it once `close` or `delete` has returned.
struct Watched(Rc<Watch>);

impl Watched {
    async fn call(&self, max_ms: u64) {
        assert!(!self.0.ended.get(), "no call once the log has ended");
        self.0.calls.set(self.0.calls.get() + 1);
        self.0.in_call.set(self.0.in_call.get() + 1);
        pause(max_ms).await;
        self.0.in_call.set(self.0.in_call.get() - 1);
    }
}

impl fanwal::Commit for Watched {
    async fn commit_offset(&self) -> Option<u64> {
        self.call(self.0.hook_ms.get()).await;
        Some(u64::MAX - 1)
    }

    async fn before_trim(&self, _offset: u64) -> std::io::Result<()> {
        self.call(self.0.hook_ms.get()).await;
        Ok(())
    }
}

/// Every operation on the log's directory so far.
fn disk_ops() -> u64 {
    Disk::current().ops(&OpFilter::any().under(DIR))
}

#[compio_sim::test]
async fn close_and_delete_wait_for_a_slow_trim_and_drop_the_commit() {
    let settings = Settings::draw();
    let watch = Rc::new(Watch::default());
    watch.hook_ms.set(compio_sim::rand::range(1..80));
    let log = settings
        .builder(Path::new(DIR))
        .commit(Watched(watch.clone()))
        .open()
        .await
        .expect("opens");
    // Appends go on, from a task of their own, until the log ends: the
    // last of them may roll a segment over while it closes.
    let appending = compio::runtime::spawn({
        let appender = Appender::new(&log);
        async move {
            loop {
                let pending: Vec<_> = (0..compio_sim::rand::range(1..30))
                    .map(|_| appender.append())
                    .collect();
                for append in pending {
                    if append.await.is_err() {
                        return;
                    }
                }
                pause(3).await;
            }
        }
    });
    // Let segments fill and trims start, then end the log while one may
    // be in a slow call.
    while watch.calls.get() == 0 {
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
    watch.ended.set(true);
    assert_eq!(
        watch.in_call.get(),
        0,
        "no call is in flight once it returns"
    );
    assert_eq!(
        Rc::strong_count(&watch),
        1,
        "the log dropped its Commit, though a handle lives"
    );
    let ops = disk_ops();
    appending.await.expect("the appends end");
    pause(200).await;
    assert_eq!(disk_ops(), ops, "nothing touches the directory after");
    if delete {
        assert!(!common::exists(Path::new(DIR)).await, "deleted");
    }
    drop(other);
}

#[compio_sim::test]
async fn a_roll_over_while_closing_starts_no_trim() {
    let settings = Settings::draw();
    let watch = Rc::new(Watch::default());
    let log = settings
        .builder(Path::new(DIR))
        .commit(Watched(watch.clone()))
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
    watch.ended.set(true);
    for append in appends {
        append.await.expect("close wrote it");
    }
    pause(100).await;
    assert_eq!(watch.calls.get(), 0, "no trim started while closing");
    assert_eq!(log.first_offset(), first, "nothing was trimmed");
    assert_eq!(Rc::strong_count(&watch), 1, "the Commit was dropped");
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), count, "everything close wrote is there");
    log.close().await.expect("closes");
}
