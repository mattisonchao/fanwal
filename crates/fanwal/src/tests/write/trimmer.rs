use std::time::Duration;

use super::*;
use crate::testing::{
    TestCommit, append_all, builder, entry, file_names, read_all, shared, temp_dir, v1_builder,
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
    let count = bases(log).len();
    while bases(log).len() == count {
        let offset = log.head();
        let got = log
            .append(&entry(offset))
            .await
            .expect("the append succeeds")
            .offset;
        assert_eq!(got, offset, "offsets in order");
    }
}

/// Waits until no automatic trim is in flight.
async fn settle(log: &Log) {
    let shared = shared(log);
    for _ in 0..10_000 {
        if !shared.state.borrow().auto_trim {
            return;
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("the automatic trim never finished");
}

/// Waits until `before_trim` has been called `calls` times.
async fn hooked(commit: &TestCommit, calls: usize) {
    for _ in 0..10_000 {
        if commit.hook_offsets().len() >= calls {
            return;
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("before_trim was never called");
}

#[compio::test]
async fn without_a_commit_nothing_is_trimmed() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..2500).await;
    settle(&log).await;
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
async fn a_commit_below_the_sealed_segments_trims_nothing() {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    let log = builder(dir.path())
        .commit(commit.clone())
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..2500).await;
    settle(&log).await;
    assert!(commit.asked() > 0, "asked at each sealed segment");
    assert!(
        commit.hooks().is_empty(),
        "nothing committed, nothing trimmed"
    );
    commit.commit(5);
    roll(&log).await;
    settle(&log).await;
    assert_eq!(
        log.first_offset(),
        0,
        "segment 0 still holds uncommitted entries"
    );
    assert!(commit.hooks().is_empty(), "no hook without a trim");
}

#[compio::test]
async fn a_commit_that_advances_trims_at_the_next_sealed_segment() {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    let log = builder(dir.path())
        .commit(commit.clone())
        .recycle_segments(1)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..2500).await;
    settle(&log).await;
    let before = bases(&log);
    assert!(before.len() >= 5, "several segments: {before:?}");

    // Committed up to the end of the second segment: nothing happens until
    // a segment is sealed.
    commit.commit(before[2] - 1);
    assert_eq!(log.first_offset(), 0, "no segment sealed yet");

    roll(&log).await;
    settle(&log).await;
    assert_eq!(
        log.first_offset(),
        before[2],
        "the two committed segments go"
    );
    assert_eq!(bases(&log)[0], before[2], "from the third segment on");
    assert_eq!(
        commit.hook_offsets(),
        [before[2] - 1],
        "before_trim gets the last offset leaving"
    );
    let spares = file_names(dir.path())
        .iter()
        .filter(|name| name.starts_with("free-"))
        .count();
    assert_eq!(spares, 1, "one trimmed V2 file kept as a spare");
    read_all(&log, before[2], log.head()).await;

    // A commit inside a segment keeps it.
    let now = bases(&log);
    commit.commit(now[2]);
    roll(&log).await;
    settle(&log).await;
    assert_eq!(
        log.first_offset(),
        now[2],
        "the segment holding the commit stays"
    );
}

#[compio::test]
async fn before_trim_runs_before_the_files_go_and_its_error_skips_the_trim() {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    let log = builder(dir.path())
        .commit(commit.clone())
        .recycle_segments(0)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1000).await;
    settle(&log).await;
    let first = bases(&log)[1];
    let first_file = format!("{first:020}.seg");
    let zero_file = format!("{:020}.seg", 0);

    commit.commit(u64::MAX - 1);
    commit.fail(true);
    roll(&log).await;
    settle(&log).await;
    let hooks = commit.hooks();
    assert_eq!(hooks.len(), 1, "the hook ran once");
    assert!(
        hooks[0].1.contains(&zero_file) && hooks[0].1.contains(&first_file),
        "the segments are still there when it runs: {:?}",
        hooks[0].1
    );
    assert_eq!(log.first_offset(), 0, "its error skips the trim");
    assert!(
        file_names(dir.path()).contains(&zero_file),
        "nothing removed"
    );

    commit.fail(false);
    roll(&log).await;
    settle(&log).await;
    let last = *bases(&log).last().expect("a segment");
    assert_eq!(
        bases(&log),
        [last],
        "the next sealed segment trims them all"
    );
    assert_eq!(
        commit.hook_offsets()[1],
        last - 1,
        "up to the segment being written"
    );
    assert!(
        !file_names(dir.path()).contains(&zero_file),
        "removed, no spare kept"
    );
}

#[compio::test]
async fn v1_trims_remove_files_and_indexes_and_keep_no_spare() {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    commit.commit(u64::MAX - 1);
    let log = v1_builder(dir.path())
        .commit(commit.clone())
        .recycle_segments(3)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1500).await;
    settle(&log).await;
    let left = bases(&log);
    assert_eq!(left.len(), 1, "only the segment being written: {left:?}");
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
    let commit = TestCommit::new(dir.path());
    let log = builder(dir.path())
        .commit(commit.clone())
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1000).await;
    let mut cursor = log.cursor(0).expect("a cursor at 0");
    let read = cursor.next().await.expect("reads").expect("open");
    assert_eq!(read.offset(), 0, "the first entry");
    drop(read);

    commit.commit(log.head());
    roll(&log).await;
    settle(&log).await;
    assert!(log.first_offset() > 1, "trimmed past the cursor");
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
async fn one_trim_is_in_flight_at_a_time() {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    let log = builder(dir.path())
        .commit(commit.clone())
        .open()
        .await
        .expect("opens");
    commit.commit(u64::MAX - 1);
    commit.hold(true);
    roll(&log).await;
    hooked(&commit, 1).await;
    let asked = commit.asked();
    let held = bases(&log);
    roll(&log).await;
    roll(&log).await;
    assert_eq!(commit.asked(), asked, "not asked while a trim is in flight");
    assert_eq!(commit.hook_offsets().len(), 1, "one hook");
    assert_eq!(log.first_offset(), 0, "appends went on, nothing trimmed");

    commit.hold(false);
    settle(&log).await;
    assert_eq!(
        log.first_offset(),
        held[held.len() - 1],
        "only what that trim was asked for goes"
    );
    roll(&log).await;
    settle(&log).await;
    assert_eq!(
        bases(&log).len(),
        1,
        "the next sealed segment catches up: {:?}",
        bases(&log)
    );
}

#[compio::test]
async fn a_truncate_or_reset_while_in_flight_skips_the_trim() {
    for reset in [false, true] {
        let dir = temp_dir();
        let commit = TestCommit::new(dir.path());
        let log = builder(dir.path())
            .commit(commit.clone())
            .open()
            .await
            .expect("opens");
        append_all(&log, 0..1000).await;
        commit.commit(u64::MAX - 1);
        commit.hold(true);
        roll(&log).await;
        hooked(&commit, 1).await;
        let head = log.head();
        if reset {
            log.reset(head + 10, 0).await.expect("resets");
        } else {
            log.truncate(head - 1).await.expect("truncates");
        }
        let after = bases(&log);
        commit.hold(false);
        settle(&log).await;
        assert_eq!(bases(&log), after, "reset {reset}: the old trim is skipped");
    }
}

/// Holds a trim in its hook, ends the log (`close`, or `delete` when
/// `delete`) and checks that ending waits for the hook, trims nothing, and
/// lets go of the `Commit`.
async fn end_during_a_hook(delete: bool) {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    let log = builder(dir.path())
        .commit(commit.clone())
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1000).await;
    commit.commit(u64::MAX - 1);
    commit.hold(true);
    roll(&log).await;
    hooked(&commit, 1).await;
    let names = file_names(dir.path());
    let other = log.clone();
    let ended = Rc::new(std::cell::Cell::new(false));
    let task = compio::runtime::spawn({
        let ended = ended.clone();
        async move {
            let result = if delete {
                log.delete().await
            } else {
                log.close().await
            };
            ended.set(true);
            result
        }
    });
    compio::time::sleep(Duration::from_millis(20)).await;
    assert!(!ended.get(), "ending waits for the hook in flight");
    assert_eq!(
        file_names(dir.path()),
        names,
        "and touches no file meanwhile"
    );
    commit.hold(false);
    task.await
        .expect("the task finishes")
        .expect("the log ends");
    assert_eq!(
        commit.holders(),
        1,
        "once ended, the log holds the Commit no more, though a handle lives"
    );
    if delete {
        assert!(!dir.path().exists(), "the directory is gone");
    } else {
        assert_eq!(file_names(dir.path()), names, "nothing was trimmed");
    }
    compio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(commit.hook_offsets().len(), 1, "no hook ran after");
    drop(other);
}

#[compio::test]
async fn close_waits_for_a_trim_in_flight() {
    end_during_a_hook(false).await;
}

#[compio::test]
async fn delete_waits_for_a_trim_in_flight() {
    end_during_a_hook(true).await;
}

#[compio::test]
async fn a_roll_over_during_close_starts_no_trim() {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    commit.commit(u64::MAX - 1);
    let log = builder(dir.path())
        .commit(commit.clone())
        .open()
        .await
        .expect("opens");
    // An open batch larger than a segment: close writes it, rolling over.
    let appends: Vec<_> = (0..300).map(|_| log.append(&[7; 1000])).collect();
    let other = log.clone();
    log.close().await.expect("closes");
    for append in appends {
        append.await.expect("written by close");
    }
    assert!(bases(&other).len() > 1, "close rolled over");
    compio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(commit.asked(), 0, "no trim started once close began");
    assert_eq!(commit.holders(), 1, "the closed log let go of the Commit");
}

/// Waits until nothing but `weak` points at the log: its writer is gone.
async fn gone(weak: &Weak<Shared>) {
    for _ in 0..10_000 {
        if weak.strong_count() == 0 {
            return;
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("the log was never dropped");
}

#[compio::test]
async fn a_trim_for_a_log_that_is_gone_does_nothing() {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    commit.commit(u64::MAX - 1);
    let log = builder(dir.path()).open().await.expect("opens");
    let weak = Rc::downgrade(&shared(&log));
    log.close().await.expect("closes");
    gone(&weak).await;
    run(weak, CommitSource::new(commit.clone()), 0).await;
    assert_eq!(commit.asked(), 1, "the commit offset was asked");
    assert!(commit.hooks().is_empty(), "but no hook ran");
}

#[compio::test]
async fn a_trim_whose_log_goes_during_the_hook_stops() {
    let dir = temp_dir();
    let commit = TestCommit::new(dir.path());
    commit.commit(u64::MAX - 1);
    // No commit of its own: only the trim the test runs.
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..1000).await;
    roll(&log).await;
    let weak = Rc::downgrade(&shared(&log));
    let generation = shared(&log).state.borrow().generation;
    commit.hold(true);
    let task = compio::runtime::spawn(run(
        weak.clone(),
        CommitSource::new(commit.clone()),
        generation,
    ));
    hooked(&commit, 1).await;
    let names = file_names(dir.path());
    log.close().await.expect("closes");
    gone(&weak).await;
    commit.hold(false);
    task.await.expect("the trim ends");
    assert_eq!(file_names(dir.path()), names, "nothing was trimmed");
}
