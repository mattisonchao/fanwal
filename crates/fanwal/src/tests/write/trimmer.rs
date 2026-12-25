use std::time::Duration;

use super::*;
use crate::testing::{
    append_all, builder, entry, file_names, read_all, shared, temp_dir, v1_builder,
};
use crate::{Error, Log};

/// The bases of the log's segments.
fn bases(log: &Log) -> Vec<u64> {
    shared(log)
        .state
        .borrow()
        .segments
        .keys()
        .copied()
        .collect()
}

/// Appends entries until the log starts a new segment.
async fn roll(log: &Log) {
    let active = bases(log).last().copied();
    while bases(log).last().copied() == active {
        let offset = log.head();
        let got = log
            .append(log.next_offset(), &entry(offset))
            .await
            .expect("the append succeeds")
            .offset;
        assert_eq!(got, offset, "offsets in order");
    }
}

/// Lets the trimmer and the writer run for a while.
async fn settle() {
    compio::time::sleep(Duration::from_millis(20)).await;
}

/// Waits until `done` holds.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..5_000 {
        if done() {
            return;
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("never: {what}");
}

/// A log in `dir` with an applied watch, and the watch.
async fn watched(dir: &std::path::Path) -> (Log, CommitWatch) {
    let applied = CommitWatch::new(None);
    let log = builder(dir)
        .commit_watch(&applied)
        .open()
        .await
        .expect("opens");
    (log, applied)
}

#[test]
fn the_oldest_sealed_segment_is_the_one_to_wait_for() {
    use crate::log::Format;
    use crate::state::SegmentInfo;
    let dir = temp_dir();
    let log = compio::runtime::Runtime::new()
        .expect("a runtime")
        .block_on(builder(dir.path()).open())
        .expect("opens");
    let shared = shared(&log);
    let mut state = shared.state.borrow_mut();
    assert_eq!(oldest_sealed_last(&state), None, "only the active segment");
    state.segments.clear();
    state.segments.insert(0, SegmentInfo::sealed(Format::V2));
    state.segments.insert(100, SegmentInfo::sealed(Format::V2));
    let mut active = SegmentInfo::sealed(Format::V2);
    active.active = true;
    state.segments.insert(200, active);
    assert_eq!(oldest_sealed_last(&state), Some(99), "the first one's last");
}

#[compio::test]
async fn without_an_applied_watch_nothing_is_trimmed() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    assert!(shared(&log).trimmer.borrow().is_none(), "no trimmer");
    append_all(&log, 0..2500).await;
    settle().await;
    assert!(
        bases(&log).len() >= 5,
        "several segments: {:?}",
        bases(&log)
    );
    assert_eq!(log.first_offset(), 0, "everything is kept");
    log.trim(bases(&log)[1])
        .await
        .expect("a manual trim still works");
    assert_eq!(log.first_offset(), bases(&log)[0], "trimmed by hand");
}

#[compio::test]
async fn the_applied_offset_trims_the_sealed_segments_it_passes() {
    let dir = temp_dir();
    let (log, applied) = watched(dir.path()).await;
    roll(&log).await;
    roll(&log).await;
    roll(&log).await;
    let all = bases(&log);
    settle().await;
    assert_eq!(bases(&log), all, "nothing applied: nothing goes");
    applied.set(all[1] - 2);
    settle().await;
    assert_eq!(bases(&log), all, "the first segment is not all applied");
    // No seal needed: the watch wakes the trimmer.
    applied.set(all[2]);
    until("the first two segments go", || bases(&log) == all[2..]).await;
    assert_eq!(log.first_offset(), all[2], "the first offset moves");
    applied.set(u64::MAX - 1);
    until("every sealed segment goes", || bases(&log).len() == 1).await;
    read_all(&log, log.first_offset(), log.head()).await;

    // With nothing sealed, it waits for a seal.
    let first = log.first_offset();
    settle().await;
    assert_eq!(log.first_offset(), first, "the segment being written stays");
    roll(&log).await;
    until("the sealed segment goes at once", || bases(&log).len() == 1).await;
}

#[compio::test]
async fn sealed_segments_already_applied_go_once_the_log_opens() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    roll(&log).await;
    roll(&log).await;
    let head = log.head();
    log.close().await.expect("closes");
    let applied = CommitWatch::new(Some(head - 1));
    let log = builder(dir.path())
        .commit_watch(&applied)
        .open()
        .await
        .expect("reopens");
    until("trimmed after open", || bases(&log).len() == 1).await;
}

#[compio::test]
async fn v1_trims_remove_files_and_indexes_and_keep_no_spare() {
    let dir = temp_dir();
    let applied = CommitWatch::new(Some(u64::MAX - 1));
    let log = v1_builder(dir.path())
        .commit_watch(&applied)
        .recycle_segments(3)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1500).await;
    until("one segment file left", || {
        file_names(dir.path()).len() == 1
    })
    .await;
    let left = bases(&log);
    let names = file_names(dir.path());
    assert_eq!(
        names,
        [format!("{}.txnx", left[0])],
        "no sealed segment, index or spare is left"
    );
    read_all(&log, left[0], 1500).await;
}

#[compio::test]
async fn cursors_below_the_trim_get_trimmed() {
    let dir = temp_dir();
    let (log, applied) = watched(dir.path()).await;
    append_all(&log, 0..1000).await;
    let mut cursor = log.cursor(0).expect("a cursor at 0");
    let read = cursor.next().await.expect("reads").expect("open");
    assert_eq!(read.offset(), 0, "the first entry");
    drop(read);

    applied.set(log.head() - 1);
    until("trimmed past the cursor", || log.first_offset() > 1).await;
    let next = cursor.next().await;
    assert!(
        matches!(next, Err(Error::Trimmed { first }) if first == log.first_offset()),
        "the cursor is told where the log starts: {next:?}"
    );
    assert!(
        matches!(log.cursor(0), Err(Error::Trimmed { .. })),
        "and a new one too"
    );
}

#[compio::test]
async fn a_truncate_wakes_the_trimmer_to_look_again() {
    let dir = temp_dir();
    let (log, applied) = watched(dir.path()).await;
    roll(&log).await;
    roll(&log).await;
    let all = bases(&log);
    // Waits for the last entry of the first segment.
    applied.set(all[1] - 2);
    settle().await;
    // Cut into the first segment: nothing is sealed any more.
    log.truncate(all[1] - 5).await.expect("truncates");
    assert_eq!(bases(&log), [0], "one segment, being written");
    applied.set(u64::MAX - 1);
    settle().await;
    assert_eq!(bases(&log), [0], "nothing sealed, nothing trimmed");
    roll(&log).await;
    until("the next seal is trimmed", || bases(&log).len() == 1).await;
}

/// Ends the log (`close`, or `delete` when `delete`) and checks that the
/// trimmer stopped and the watch is free.
async fn end(delete: bool) {
    let dir = temp_dir();
    let (log, applied) = watched(dir.path()).await;
    roll(&log).await;
    let shared = shared(&log);
    assert!(shared.trimmer.borrow().is_some(), "a trimmer runs");
    let other = log.clone();
    if delete {
        log.delete().await.expect("deletes");
    } else {
        log.close().await.expect("closes");
    }
    assert!(shared.trimmer.borrow().is_none(), "stopped and joined");
    assert!(shared.watches.borrow().is_none(), "the watches let go");
    let held = applied.hold();
    assert!(held.is_some(), "the watch is free for another log");
    drop(held);
    applied.set(u64::MAX - 1);
    settle().await;
    assert!(
        matches!(other.trim(0).await, Err(Error::Closed)),
        "closed for every handle"
    );
}

#[compio::test]
async fn close_stops_the_trimmer() {
    end(false).await;
}

#[compio::test]
async fn delete_stops_the_trimmer() {
    end(true).await;
}

#[compio::test]
async fn the_trimmer_of_a_dropped_log_stops() {
    let dir = temp_dir();
    let (log, applied) = watched(dir.path()).await;
    roll(&log).await;
    let weak = std::rc::Rc::downgrade(&shared(&log));
    drop(log);
    until("the log's state is gone", || weak.upgrade().is_none()).await;
    assert!(applied.hold().is_some(), "and the watch is free");
    until("the trimmer's wait comes off with it", || {
        applied.waiting() == 0
    })
    .await;
}

#[compio::test]
async fn first_of_tells_which_came_first() {
    assert!(first_of(async {}, std::future::pending()).await, "wanted");
    assert!(!first_of(std::future::pending(), async {}).await, "other");
    assert!(first_of(async {}, async {}).await, "wanted when both are");
}

/// Hooks whose `before_trim` waits while `hold` is set.
#[derive(Clone, Default)]
struct Held {
    hold: std::rc::Rc<std::cell::Cell<bool>>,
    calls: std::rc::Rc<std::cell::Cell<u32>>,
}

impl crate::Hooks for Held {
    async fn before_trim(&self, _offset: u64) -> std::io::Result<()> {
        self.calls.set(self.calls.get() + 1);
        while self.hold.get() {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    }
}

#[compio::test]
async fn close_during_before_trim_waits_for_it_and_trims_nothing() {
    let dir = temp_dir();
    let applied = CommitWatch::new(None);
    let hooks = Held::default();
    hooks.hold.set(true);
    let log = builder(dir.path())
        .commit_watch(&applied)
        .hooks(hooks.clone())
        .open()
        .await
        .expect("opens");
    roll(&log).await;
    let all = bases(&log);
    applied.set(all[1] - 1);
    until("the hook runs", || hooks.calls.get() == 1).await;
    let closing = compio::runtime::spawn(log.clone().close());
    settle().await;
    assert!(!closing.is_finished(), "close waits for the hook");
    hooks.hold.set(false);
    closing.await.expect("the close task").expect("closes");
    assert_eq!(bases(&log), all, "the trim the hook ran for never ran");
}

/// Hooks whose `before_trim` always fails.
struct Failing;

impl crate::Hooks for Failing {
    async fn before_trim(&self, _offset: u64) -> std::io::Result<()> {
        Err(std::io::Error::other("the flush failed"))
    }
}

/// The log closes while the trimmer is woken by the applied offset but has
/// not run yet: close's wake-up comes before the trimmer reads where its
/// next wait starts. Its hook then fails; it must see the close and stop,
/// not wait for a wake-up that already came.
#[compio::test]
async fn a_trimmer_woken_as_the_log_closes_stops_after_a_failed_hook() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .hooks(Failing)
        .open()
        .await
        .expect("opens");
    roll(&log).await;
    let shared = shared(&log);
    let all = bases(&log);
    let applied = CommitWatch::new(None);
    let wake = shared.trimmer_wake.clone();
    let trimmer = compio::runtime::spawn(run(
        std::rc::Rc::downgrade(&shared),
        applied.subscribe(),
        wake.clone(),
    ));
    settle().await;
    assert!(!trimmer.is_finished(), "it waits for the applied offset");
    // In one go, as the writer runs close before the trimmer runs again:
    // the offset is reached, then close stops it and wakes it.
    applied.set(all[1] - 1);
    shared.trimmer_stop.set(true);
    wake.notify();
    let stopped = compio::time::timeout(Duration::from_secs(5), trimmer).await;
    assert!(stopped.is_ok(), "the trimmer stopped");
    assert_eq!(bases(&log), all, "and trimmed nothing");
}

#[compio::test]
async fn the_application_subscribes_to_the_applied_watch_beside_the_trimmer() {
    use std::cell::Cell;
    use std::rc::Rc;

    let dir = temp_dir();
    let (log, applied) = watched(dir.path()).await;
    roll(&log).await;
    roll(&log).await;
    let all = bases(&log);
    settle().await;
    assert_eq!(applied.waiting(), 1, "the trimmer waits");
    // Waiters below, at and past the trimmer's target.
    let targets = [all[1] - 2, all[1] - 1, all[2] + 5];
    let done: Rc<Vec<Cell<bool>>> = Rc::new(targets.iter().map(|_| Cell::new(false)).collect());
    let tasks: Vec<_> = targets
        .iter()
        .enumerate()
        .map(|(i, &target)| {
            let mut subscription = applied.subscribe();
            let done = done.clone();
            compio::runtime::spawn(async move {
                subscription.wait(target).await;
                done[i].set(true);
            })
        })
        .collect();
    settle().await;
    assert_eq!(applied.waiting(), 4, "the trimmer and three more");
    applied.set(all[1] - 1);
    until("the first segment goes", || bases(&log) == all[1..]).await;
    until("the two reached waiters resolve", || {
        done[0].get() && done[1].get()
    })
    .await;
    assert!(!done[2].get(), "the one past it still waits");
    applied.set(all[2] + 5);
    until("the second segment goes", || bases(&log) == all[2..]).await;
    for task in tasks {
        task.await.expect("each waiter resolves");
    }
    log.close().await.expect("closes");
    assert_eq!(
        applied.waiting(),
        0,
        "closed: the trimmer's wait is off too"
    );
    assert_eq!(applied.subscriptions(), 0, "and its subscription is gone");
}
