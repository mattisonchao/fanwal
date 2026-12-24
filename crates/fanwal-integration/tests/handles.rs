//! The handles beside `append`: `wait_durable` racing appends, truncates,
//! close and a failed disk; a cloned `Append` awaited by several
//! tasks; and a `WeakLog`, held by a `Commit`, that keeps nothing alive.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::RefCell;
use std::io;
use std::path::Path;
use std::rc::Rc;

use compio::runtime::JoinHandle;
use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::{Commit, Error, LogStatus, WeakLog};

use common::{Appender, Settings, check_range, entry, pause};

const DIR: &str = "/wal";

/// What a future that waits for an entry came to, whichever of the two
/// errors of a kind it saw: both futures look at the same state, but may
/// be polled at different moments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Durable,
    /// A truncate dropped the entry.
    Dropped,
    /// The log failed or closed first.
    Ended,
}

fn outcome<T>(result: &Result<T, Error>) -> Outcome {
    match result {
        Ok(_) => Outcome::Durable,
        Err(Error::OutOfRange { .. } | Error::Trimmed { .. }) => Outcome::Dropped,
        Err(Error::Failed(_) | Error::Closed) => Outcome::Ended,
        Err(other) => panic!("an unexpected error: {other:?}"),
    }
}

async fn joined<T>(task: JoinHandle<T>) -> T {
    task.await.expect("the task finishes")
}

#[compio_sim::test]
async fn wait_durable_agrees_with_append_under_truncates_and_close() {
    let settings = Settings::draw();
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    // Per append: its result and a waiter's for its offset, each awaited
    // by a task of its own.
    let mut pairs = Vec::new();
    // Waiters for offsets not handed out yet.
    let mut ahead = Vec::new();
    let mut rewinds = 0;
    for _ in 0..compio_sim::rand::range(10..40) {
        for _ in 0..compio_sim::rand::range(1..15) {
            let offset = log.next_offset();
            let append = log.append(&entry(offset));
            let waiter = log.wait_durable(offset);
            pairs.push((
                offset,
                compio::runtime::spawn(async move { outcome(&append.await) }),
                compio::runtime::spawn(async move { outcome(&waiter.await) }),
            ));
        }
        if compio_sim::rand::chance(0.3) {
            let offset = log.next_offset() + compio_sim::rand::range(0..30);
            let waiter = log.wait_durable(offset);
            ahead.push(compio::runtime::spawn(waiter));
        }
        if compio_sim::rand::chance(0.2) {
            let before = log.head();
            // What was durable stays so for a waiter made before.
            let durable = before.checked_sub(1).map(|last| log.wait_durable(last));
            if compio_sim::rand::chance(0.5) {
                let head = compio_sim::rand::range(log.first_offset()..log.head() + 1);
                log.truncate(head).await.expect("truncates");
            } else {
                // Below the first offset: empties the log.
                let head = compio_sim::rand::range(0..log.first_offset() + 1);
                log.truncate(head).await.expect("empties the log");
            }
            rewinds += 1;
            if let Some(durable) = durable {
                durable.await.expect("durable before the rewind");
            }
        }
        pause(5).await;
    }
    let before_close = log.head();
    if before_close > 0 {
        log.wait_durable(before_close - 1)
            .await
            .expect("below the head");
    }
    // Close with appends and waiters in flight.
    log.clone().close().await.expect("closes");
    assert_eq!(log.status(), LogStatus::Closed, "closed");
    // Close wrote what was in flight.
    let head = log.head();
    for (offset, append, waiter) in pairs {
        let append = joined(append).await;
        let waiter = joined(waiter).await;
        assert_eq!(append, waiter, "offset {offset}: the append and its waiter");
        if rewinds == 0 {
            assert_ne!(append, Outcome::Dropped, "nothing rewound");
        }
    }
    for waiter in ahead {
        let result = joined(waiter).await;
        if rewinds == 0 {
            assert!(
                matches!(result, Ok(()) | Err(Error::Closed)),
                "durable, or ended by the close: {result:?}"
            );
        } else {
            let _ = outcome(&result);
        }
    }
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), head, "the head waited for is on disk");
    check_range(&log, log.first_offset(), head).await;
}

#[compio_sim::test]
async fn wait_durable_fails_with_a_failed_disk() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings.builder(dir).open().await.expect("opens");
    let appender = Appender::new(&log);
    Disk::current().fail_at(
        compio_sim::rand::range(1..40),
        libc::EIO,
        OpFilter::any().under(dir).kinds([DiskOp::Write]),
    );
    let mut waiters = Vec::new();
    loop {
        let pending: Vec<_> = (0..compio_sim::rand::range(1..6))
            .map(|_| {
                let offset = log.next_offset();
                let append = appender.append();
                let waiter = log.wait_durable(offset);
                waiters.push((offset, compio::runtime::spawn(waiter)));
                append
            })
            .collect();
        let mut failed = false;
        for append in pending {
            failed |= append.await.is_err();
        }
        if failed {
            break;
        }
        pause(3).await;
    }
    assert_eq!(
        log.status(),
        LogStatus::Failed,
        "the write failure stopped the log"
    );
    let head = log.head();
    for (offset, waiter) in waiters {
        let result = joined(waiter).await;
        if offset < head {
            assert!(result.is_ok(), "{offset} was durable: {result:?}");
        } else {
            assert!(
                matches!(result, Err(Error::Failed(_))),
                "{offset} never will be: {result:?}"
            );
        }
    }
    assert!(
        matches!(log.wait_durable(head).await, Err(Error::Failed(_))),
        "a waiter made after the failure fails at once"
    );
    drop(log);
    Disk::current().stop_failing();
    let log = settings.builder(dir).open().await.expect("reopens");
    assert!(log.head() >= head, "every durable entry is there");
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn clones_of_an_append_awaited_by_several_tasks_agree() {
    let settings = Settings::draw();
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    let appender = Appender::new(&log);
    let mut groups = Vec::new();
    for _ in 0..compio_sim::rand::range(5..30) {
        for _ in 0..compio_sim::rand::range(1..8) {
            let append = appender.append();
            let tasks: Vec<_> = (0..compio_sim::rand::range(1..5))
                .map(|_| {
                    let clone = append.clone();
                    compio::runtime::spawn(async move {
                        pause(10).await;
                        format!("{:?}", clone.await)
                    })
                })
                .collect();
            // The original is dropped or awaited too.
            let original = compio_sim::rand::chance(0.5)
                .then(|| compio::runtime::spawn(async move { format!("{:?}", append.await) }));
            groups.push((tasks, original));
        }
        if compio_sim::rand::chance(0.2) {
            let head = compio_sim::rand::range(log.first_offset()..log.head() + 1);
            log.truncate(head).await.expect("truncates");
        }
        pause(5).await;
    }
    if compio_sim::rand::chance(0.5) {
        log.clone().close().await.expect("closes");
    }
    for (tasks, original) in groups {
        let mut results = Vec::new();
        for task in tasks {
            results.push(joined(task).await);
        }
        if let Some(original) = original {
            results.push(joined(original).await);
        }
        assert!(
            results.windows(2).all(|pair| pair[0] == pair[1]),
            "every clone resolves the same: {results:?}"
        );
    }
}

/// Commits everything durable, through a `WeakLog` set once the log is
/// open.
struct HeadCommit(Rc<RefCell<WeakLog>>);

impl Commit for HeadCommit {
    async fn commit_offset(&self) -> Option<u64> {
        let log = self.0.borrow().upgrade()?;
        log.head().checked_sub(1)
    }

    async fn before_trim(&self, _offset: u64) -> io::Result<()> {
        Ok(())
    }
}

#[compio_sim::test]
async fn a_weak_log_in_a_commit_trims_and_keeps_nothing_alive() {
    let settings = Settings::draw();
    let weak = Rc::new(RefCell::new(WeakLog::default()));
    let log = settings
        .builder(Path::new(DIR))
        .commit(HeadCommit(weak.clone()))
        .open()
        .await
        .expect("opens");
    *weak.borrow_mut() = log.downgrade();
    let appender = Appender::new(&log);
    for _ in 0..200 {
        let pending: Vec<_> = (0..20).map(|_| appender.append()).collect();
        for append in pending {
            append.await.expect("appends");
        }
        pause(3).await;
        if log.first_offset() > 0 {
            break;
        }
    }
    assert!(
        log.first_offset() > 0,
        "the commit read the head and trimmed"
    );

    let handle = log.clone();
    log.close().await.expect("closes");
    let upgraded = weak.borrow().upgrade().expect("a handle still lives");
    assert_eq!(upgraded.status(), LogStatus::Closed, "the closed log");
    drop(upgraded);
    drop(handle);
    drop(appender);
    pause(5).await;
    assert!(
        weak.borrow().upgrade().is_none(),
        "the Commit's WeakLog kept nothing alive"
    );
}

#[compio_sim::test]
async fn a_weak_log_upgrades_to_nothing_once_the_log_is_dropped() {
    let settings = Settings::draw();
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    let weak = log.downgrade();
    let upgraded = weak.upgrade().expect("alive");
    upgraded.append(b"x").await.expect("appends through it");
    drop(upgraded);
    drop(log);
    assert!(weak.upgrade().is_none(), "dropped with the last handle");
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), 1, "the entry appended through the upgrade");
    log.close().await.expect("closes");
}
