use std::time::Duration;

use super::*;
use crate::testing::{
    SEGMENT, append_all, builder, entry, file_names, read_all, shared, temp_dir, v1_builder,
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
            .append(&entry(offset))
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
        applied.clone(),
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

#[test]
fn due_counts_the_bytes_after_a_segment() {
    use crate::log::Format;
    use crate::state::{IndexPoint, SegmentInfo};
    let point = |first_offset, position| IndexPoint {
        first_offset,
        position,
        crc: 0,
    };
    let dir = temp_dir();
    let log = compio::runtime::Runtime::new()
        .expect("a runtime")
        .block_on(builder(dir.path()).open())
        .expect("opens");
    let shared = shared(&log);
    let mut state = shared.state.borrow_mut();
    state.segments.clear();
    state.segments.insert(0, SegmentInfo::sealed(Format::V2));
    let mut second = SegmentInfo::sealed(Format::V2);
    second.written = 1000;
    second.index = vec![point(100, 0), point(150, 500)];
    state.segments.insert(100, second);
    let mut active = SegmentInfo::sealed(Format::V2);
    active.active = true;
    active.written = 300;
    active.index = vec![point(200, 0), point(260, 200)];
    state.segments.insert(200, active);
    state.head = 300;

    assert_eq!(due(&state, 0, 0), Due::At(99), "0: the segment's last");
    assert_eq!(
        due(&state, 0, 1),
        Due::At(149),
        "up to the first start past it"
    );
    assert_eq!(due(&state, 0, 500), Due::At(149), "a start exactly there");
    assert_eq!(
        due(&state, 0, 501),
        Due::At(199),
        "a byte more: the segment"
    );
    assert_eq!(due(&state, 0, 1000), Due::At(199), "the whole segment");
    assert_eq!(due(&state, 0, 1001), Due::At(259), "into the next one");
    assert_eq!(due(&state, 0, 1200), Due::At(259), "a start exactly there");
    assert_eq!(due(&state, 0, 1201), Due::At(299), "up to the head");
    assert_eq!(due(&state, 0, 1300), Due::At(299), "everything written");
    assert_eq!(due(&state, 0, 1301), Due::Later(300), "more than written");
    assert_eq!(due(&state, 100, 1), Due::At(259), "in the active one");
    assert_eq!(due(&state, 100, 301), Due::Later(300), "past its head");
    assert_eq!(due(&state, 200, 0), Due::Later(300), "never the active one");

    // A segment sealed before the log opened: only its indexed starts.
    state.segments.get_mut(&100).expect("the second").written = 0;
    assert_eq!(due(&state, 0, 501), Due::At(259), "500 known bytes");
    assert_eq!(due(&state, 0, 700), Due::At(259), "then the next one's");
    assert_eq!(due(&state, 0, 801), Due::Later(300), "800 known in all");

    assert_eq!(trimmable_last(&state, 258, 501), None, "one entry short");
    assert_eq!(trimmable_last(&state, 259, 501), Some(99), "the first");
    assert_eq!(trimmable_last(&state, 299, 0), Some(199), "both at once");
}

/// A log in `dir` with an applied watch, keeping `retain` applied bytes
/// after a segment, and the watch.
async fn retaining(dir: &std::path::Path, retain: u64) -> (Log, CommitWatch) {
    let applied = CommitWatch::new(None);
    let log = builder(dir)
        .commit_watch(&applied)
        .retain_size(retain)
        .open()
        .await
        .expect("opens");
    (log, applied)
}

/// The bytes the log knows of the segment with `base`.
fn known(log: &Log, base: u64) -> u64 {
    known_bytes(&shared(log).state.borrow().segments[&base])
}

/// The first offsets of the indexed record starts of the segment with
/// `base`, and their positions.
fn starts(log: &Log, base: u64) -> Vec<(u64, u64)> {
    shared(log).state.borrow().segments[&base]
        .index
        .iter()
        .map(|point| (point.first_offset, point.position))
        .collect()
}

/// Four segments, the last being written, as each test log here has them:
/// the writes, one entry at a time, are the same in every log.
async fn four_segments(log: &Log) -> Vec<u64> {
    roll(log).await;
    roll(log).await;
    roll(log).await;
    bases(log)
}

#[compio::test]
async fn a_retain_size_of_zero_trims_as_without_one() {
    let dir = temp_dir();
    let (log, applied) = retaining(dir.path(), 0).await;
    let all = four_segments(&log).await;
    applied.set(all[1] - 2);
    settle().await;
    assert_eq!(bases(&log), all, "the first segment is not all applied");
    applied.set(all[1] - 1);
    until("the first segment goes", || bases(&log) == all[1..]).await;
}

#[compio::test]
async fn a_segment_waits_for_the_applied_bytes_after_it() {
    // The layout, from a log that never trims.
    let probe = temp_dir();
    let log = builder(probe.path()).open().await.expect("opens");
    let all = four_segments(&log).await;
    let second = known(&log, all[1]);
    let third = starts(&log, all[2]);
    assert!(
        third.len() >= 3,
        "the third segment spans blocks: {third:?}"
    );
    let (start, position) = third[1];
    let (later, _) = third[2];
    log.close().await.expect("closes");

    // Exactly the bytes up to the second start of the third segment.
    let dir = temp_dir();
    let (log, applied) = retaining(dir.path(), second + position).await;
    assert_eq!(four_segments(&log).await, all, "the same layout");
    applied.set(all[2] - 1);
    settle().await;
    assert_eq!(bases(&log), all, "a segment of bytes is not enough");
    applied.set(start - 2);
    settle().await;
    assert_eq!(bases(&log), all, "a record short, though written");
    applied.set(start - 1);
    until("enough applied bytes", || bases(&log) == all[1..]).await;
    log.close().await.expect("closes");

    // One byte more: up to the next start.
    let dir = temp_dir();
    let (log, applied) = retaining(dir.path(), second + position + 1).await;
    four_segments(&log).await;
    applied.set(start - 1);
    settle().await;
    assert_eq!(bases(&log), all, "a byte short");
    applied.set(later - 1);
    until("enough applied bytes", || bases(&log) == all[1..]).await;
}

/// Checks what the trimmer left with everything applied: the bytes after
/// the oldest segment are short of `retain` (else it would have gone),
/// with the segment they are not.
fn check_retained(log: &Log, retain: u64) {
    let shared = shared(log);
    let state = shared.state.borrow();
    let sizes: Vec<u64> = state.segments.values().map(known_bytes).collect();
    let after: u64 = sizes[1..].iter().sum();
    assert!(after < retain, "the oldest segment is needed: {sizes:?}");
    if log.first_offset() > 0 {
        assert!(
            after + sizes[0] >= retain,
            "the one before was not: {sizes:?}"
        );
    }
}

async fn several_segments_go_at_once(v1: bool) {
    let dir = temp_dir();
    let applied = CommitWatch::new(None);
    let retain = SEGMENT + SEGMENT / 2;
    let builder = if v1 { v1_builder } else { builder };
    let log = builder(dir.path())
        .commit_watch(&applied)
        .retain_size(retain)
        .open()
        .await
        .expect("opens");
    for _ in 0..6 {
        roll(&log).await;
    }
    let all = bases(&log);
    settle().await;
    assert_eq!(bases(&log), all, "nothing applied");
    applied.set(log.head() - 1);
    until("several segments go", || bases(&log).len() <= all.len() - 3).await;
    settle().await;
    check_retained(&log, retain);
    assert!(bases(&log).len() >= 3, "a segment and a half stays");
    read_all(&log, log.first_offset(), log.head()).await;
}

#[compio::test]
async fn several_segments_go_at_once_in_v2() {
    several_segments_go_at_once(false).await;
}

#[compio::test]
async fn several_segments_go_at_once_in_v1() {
    several_segments_go_at_once(true).await;
}

#[compio::test]
async fn a_truncate_recounts_the_bytes_after_a_segment() {
    let probe = temp_dir();
    let log = builder(probe.path()).open().await.expect("opens");
    let all = four_segments(&log).await;
    let second = known(&log, all[1]);
    let (start, position) = starts(&log, all[2])[1];
    log.close().await.expect("closes");

    let dir = temp_dir();
    let (log, applied) = retaining(dir.path(), second + position).await;
    four_segments(&log).await;
    applied.set(start - 2);
    settle().await;
    // The bytes the first segment waited for are cut.
    log.truncate(all[2] + 1).await.expect("truncates");
    assert_eq!(bases(&log), all[..3], "the third is being written");
    applied.set(start - 1);
    settle().await;
    assert_eq!(bases(&log), all[..3], "too few bytes after the cut");
    applied.set(u64::MAX - 1);
    settle().await;
    assert_eq!(bases(&log), all[..3], "too few, all applied");
    roll(&log).await;
    roll(&log).await;
    until("the first goes once enough follow it", || {
        log.first_offset() > 0
    })
    .await;
    check_retained(&log, second + position);
}
