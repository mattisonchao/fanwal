use std::time::Duration;

use super::*;
use crate::testing::{builder, entry, shared, temp_dir};
use crate::{CommitWatch, Log};

/// What a [`Recorder`] saw, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seen {
    BeforeTrim(u64),
    AfterTrim(u64),
    Seal(SealedSegment),
    Recover(Recovery),
    DiskFull,
    Failed(String),
}

/// Hooks that record each call; `before_trim` fails while `fail` is set.
#[derive(Clone, Default)]
struct Recorder {
    seen: Rc<RefCell<Vec<Seen>>>,
    fail: Rc<Cell<bool>>,
}

impl Recorder {
    fn seen(&self) -> Vec<Seen> {
        self.seen.borrow().clone()
    }

    fn count(&self, matches: impl Fn(&Seen) -> bool) -> usize {
        self.seen
            .borrow()
            .iter()
            .filter(|seen| matches(seen))
            .count()
    }
}

impl Hooks for Recorder {
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        self.seen.borrow_mut().push(Seen::BeforeTrim(offset));
        if self.fail.get() {
            return Err(io::Error::other("the flush failed"));
        }
        Ok(())
    }

    async fn after_trim(&self, first_offset: u64) {
        self.seen.borrow_mut().push(Seen::AfterTrim(first_offset));
    }

    async fn on_seal(&self, segment: SealedSegment) {
        self.seen.borrow_mut().push(Seen::Seal(segment));
    }

    async fn on_recover(&self, recovery: Recovery) {
        self.seen.borrow_mut().push(Seen::Recover(recovery));
    }

    async fn on_disk_full(&self) {
        self.seen.borrow_mut().push(Seen::DiskFull);
    }

    async fn on_failed(&self, error: Arc<io::Error>) {
        self.seen.borrow_mut().push(Seen::Failed(error.to_string()));
    }
}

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
        log.append(offset, &entry(offset)).await.expect("appends");
    }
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

#[compio::test]
async fn the_queue_runs_recovery_then_each_seal_in_order() {
    let dir = temp_dir();
    let hooks = Recorder::default();
    let log = builder(dir.path())
        .initial_offset(10)
        .hooks(hooks.clone())
        .open()
        .await
        .expect("opens");
    roll(&log).await;
    roll(&log).await;
    let all = bases(&log);
    until("two seals", || hooks.seen().len() == 3).await;
    let written = |base: u64| shared(&log).state.borrow().segments[&base].written;
    assert_eq!(
        hooks.seen(),
        [
            Seen::Recover(Recovery {
                head: 10,
                dropped_bytes: 0,
                created: true,
            }),
            Seen::Seal(SealedSegment {
                first_offset: all[0],
                last_offset: all[1] - 1,
                bytes: written(all[0]),
            }),
            Seen::Seal(SealedSegment {
                first_offset: all[1],
                last_offset: all[2] - 1,
                bytes: written(all[1]),
            }),
        ],
        "recovery first, then the seals"
    );
    assert!(written(all[0]) > 0, "a sealed segment has bytes");
}

#[compio::test]
async fn before_trim_runs_before_the_segments_go_and_after_trim_after() {
    let dir = temp_dir();
    let hooks = Recorder::default();
    let applied = CommitWatch::new(None);
    let log = builder(dir.path())
        .commit_watch(&applied)
        .hooks(hooks.clone())
        .open()
        .await
        .expect("opens");
    roll(&log).await;
    roll(&log).await;
    let all = bases(&log);
    applied.set(all[2] + 3);
    until("trimmed", || {
        hooks.count(|seen| matches!(seen, Seen::AfterTrim(_))) == 1
    })
    .await;
    let trims: Vec<Seen> = hooks
        .seen()
        .into_iter()
        .filter(|seen| matches!(seen, Seen::BeforeTrim(_) | Seen::AfterTrim(_)))
        .collect();
    assert_eq!(
        trims,
        [Seen::BeforeTrim(all[2] - 1), Seen::AfterTrim(all[2])],
        "the hook gets the last entry that goes, then the new first offset"
    );
    assert_eq!(bases(&log), all[2..], "both sealed segments went");
}

#[compio::test]
async fn a_failed_before_trim_skips_the_trim_until_the_next_change() {
    let dir = temp_dir();
    let hooks = Recorder::default();
    hooks.fail.set(true);
    let applied = CommitWatch::new(None);
    let log = builder(dir.path())
        .commit_watch(&applied)
        .hooks(hooks.clone())
        .open()
        .await
        .expect("opens");
    roll(&log).await;
    let all = bases(&log);
    applied.set(all[1] - 1);
    let befores = |hooks: &Recorder| hooks.count(|seen| matches!(seen, Seen::BeforeTrim(_)));
    until("asked once", || befores(&hooks) == 1).await;
    compio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(befores(&hooks), 1, "no retry in a loop");
    assert_eq!(bases(&log), all, "nothing trimmed");
    hooks.fail.set(false);
    applied.set(all[1]);
    until("retried and trimmed", || bases(&log) == all[1..]).await;
    assert_eq!(befores(&hooks), 2, "once more, on the watch's move");
}

#[compio::test]
async fn on_failed_gets_the_cause_once() {
    let dir = temp_dir();
    let hooks = Recorder::default();
    let log = builder(dir.path())
        .hooks(hooks.clone())
        .open()
        .await
        .expect("opens");
    log.append(log.next_offset(), b"entry")
        .await
        .expect("appends");
    log.inject_writer_panic();
    let failed = log.append(log.next_offset(), b"late").await;
    assert!(failed.is_err(), "the log stopped");
    let _ = log.truncate(0).await;
    until("told", || {
        hooks.count(|seen| matches!(seen, Seen::Failed(_))) == 1
    })
    .await;
    compio::time::sleep(Duration::from_millis(10)).await;
    let failures: Vec<Seen> = hooks
        .seen()
        .into_iter()
        .filter(|seen| matches!(seen, Seen::Failed(_)))
        .collect();
    assert_eq!(failures.len(), 1, "once: {failures:?}");
    assert!(
        matches!(&failures[0], Seen::Failed(cause) if cause.contains("panicked")),
        "with the cause: {failures:?}"
    );
}

#[compio::test]
async fn close_runs_what_is_queued_and_drops_the_hooks() {
    for delete in [false, true] {
        let dir = temp_dir();
        let hooks = Recorder::default();
        let log = builder(dir.path())
            .hooks(hooks.clone())
            .open()
            .await
            .expect("opens");
        roll(&log).await;
        let other = log.clone();
        if delete {
            log.delete().await.expect("deletes");
        } else {
            log.close().await.expect("closes");
        }
        assert!(
            hooks
                .seen()
                .iter()
                .any(|seen| matches!(seen, Seen::Seal(_))),
            "delete {delete}: the seal queued before ran"
        );
        assert_eq!(
            Rc::strong_count(&hooks.seen),
            1,
            "delete {delete}: the log let go of its hooks, though a handle lives"
        );
        assert!(
            shared(&other).hook_task.borrow().is_none(),
            "the hook task is joined"
        );
    }
}

#[compio::test]
async fn without_hooks_nothing_is_queued() {
    let queue = HookQueue::new(None);
    queue.push(HookEvent::DiskFull);
    assert!(queue.events.borrow().is_empty(), "no hooks, no queue");
    assert!(queue.before_trim(5).await.is_ok(), "nothing stops a trim");
    queue.close();
    HookQueue::run(Rc::new(queue)).await;
}

#[test]
fn the_default_hooks_do_nothing() {
    struct Nothing;
    impl Hooks for Nothing {}
    let hooks = HooksSource::new(Nothing);
    assert_eq!(format!("{hooks:?}"), "Hooks");
    compio::runtime::Runtime::new()
        .expect("a runtime")
        .block_on(async {
            let hooks = hooks.0;
            assert!(hooks.before_trim(1).await.is_ok(), "never fails");
            hooks.after_trim(1).await;
            hooks
                .on_seal(SealedSegment {
                    first_offset: 0,
                    last_offset: 1,
                    bytes: 2,
                })
                .await;
            hooks
                .on_recover(Recovery {
                    head: 0,
                    dropped_bytes: 0,
                    created: true,
                })
                .await;
            hooks.on_disk_full().await;
            hooks.on_failed(Arc::new(io::Error::other("x"))).await;
        });
}

#[compio::test]
async fn the_queue_runs_each_kind_of_event_and_stops_without_hooks() {
    let hooks = Recorder::default();
    let queue = Rc::new(HookQueue::new(Some(HooksSource::new(hooks.clone()))));
    queue.push(HookEvent::DiskFull);
    queue.push(HookEvent::AfterTrim(7));
    queue.close();
    HookQueue::run(queue.clone()).await;
    assert_eq!(
        hooks.seen(),
        [Seen::DiskFull, Seen::AfterTrim(7)],
        "in order"
    );

    // Hooks let go of while an event waits: the task stops.
    let queue = Rc::new(HookQueue::new(Some(HooksSource::new(hooks.clone()))));
    queue.push(HookEvent::DiskFull);
    queue.hooks.borrow_mut().take();
    HookQueue::run(queue).await;
    assert_eq!(hooks.seen().len(), 2, "nothing more ran");
}

/// A reset seals none of the segments it removes and runs no trim hook;
/// the trimmer goes on with the new log's segments, against the applied
/// offset as it stands.
#[compio::test]
async fn a_reset_runs_no_hook_and_the_trimmer_goes_on() {
    let dir = temp_dir();
    let hooks = Recorder::default();
    let applied = CommitWatch::new(None);
    let log = builder(dir.path())
        .commit_watch(&applied)
        .hooks(hooks.clone())
        .open()
        .await
        .expect("opens");
    roll(&log).await;
    roll(&log).await;
    let all = bases(&log);
    // Not even the first segment is all applied.
    applied.set(all[1] - 2);
    compio::time::sleep(Duration::from_millis(20)).await;
    let before = hooks.seen();
    log.reset(50_000, 0)
        .await
        .expect("resets past the applied offset");
    assert_eq!(bases(&log), [50_000], "one new segment");
    roll(&log).await;
    compio::time::sleep(Duration::from_millis(20)).await;
    let seen = hooks.seen();
    assert!(
        matches!(
            seen[before.len()..],
            [Seen::Seal(SealedSegment { first_offset: 50_000, last_offset, .. })]
                if last_offset == bases(&log)[1] - 1
        ),
        "only the new log's seal: no seal, trim or other hook for the reset"
    );
    assert_eq!(bases(&log).len(), 2, "not applied: nothing trimmed");
    applied.set(u64::MAX - 1);
    until("the new log's sealed segment goes", || {
        bases(&log).len() == 1
    })
    .await;

    // A reset below the applied offset: the new log's segments count as
    // applied once sealed.
    log.reset(0, 0)
        .await
        .expect("resets below the applied offset");
    assert_eq!(bases(&log), [0], "one new segment");
    roll(&log).await;
    until("sealed and trimmed at once", || bases(&log).len() == 1).await;
    assert!(log.first_offset() > 0, "trimmed");
    log.close().await.expect("closes");
}
