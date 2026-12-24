use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::task::Poll;

use crate::log::CommitWatch;
use crate::state::{Command, SegmentInfo, Shared, Signal, State, Status};

/// Starts the log's trimmer: one task for the log's life, which trims the
/// sealed segments the application has applied (see [`run`]).
pub(crate) fn start(shared: &Rc<Shared>, applied: CommitWatch) {
    let task = compio::runtime::spawn(run(
        Rc::downgrade(shared),
        applied,
        shared.trimmer_wake.clone(),
    ));
    *shared.trimmer.borrow_mut() = Some(task);
}

/// The base and last offset of the oldest sealed segment, the one a trim
/// removes first; `None` while no segment is sealed.
fn oldest_sealed(state: &State) -> Option<(u64, u64)> {
    let (base, info) = state.segments.iter().next()?;
    if info.active {
        return None;
    }
    state.next_segment(*base).map(|next| (*base, next - 1))
}

/// The last offset of the oldest sealed segment; `None` while no segment
/// is sealed.
fn oldest_sealed_last(state: &State) -> Option<u64> {
    oldest_sealed(state).map(|(_, last)| last)
}

/// Where the applied offset must reach for a sealed segment to be trimmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Due {
    /// At this offset: the segment's last entry, and far enough on that the
    /// applied entries after it take the bytes to retain.
    At(u64),
    /// Past what the log holds, whose head this is: the entries after the
    /// segment don't take the bytes to retain yet.
    Later(u64),
}

/// The bytes a segment holds as far as the log knows without reading: its
/// data end when known, else its last indexed record start. Never more
/// than it holds.
fn known_bytes(info: &SegmentInfo) -> u64 {
    info.index
        .last()
        .map_or(0, |point| point.position)
        .max(info.written)
}

/// When the sealed segment with `base` is due to be trimmed, keeping
/// `retain` bytes of applied entries after it (see
/// [`LogBuilder::retain_size`](crate::LogBuilder::retain_size)).
///
/// The bytes after the segment up to an offset are the known bytes of the
/// whole segments between, plus, in the segment that holds the offset, the
/// position of an indexed record start (or the data end) with only entries
/// up to the offset before it. The answer is the first such offset at which
/// they reach `retain`.
fn due(state: &State, base: u64, retain: u64) -> Due {
    let Some(next) = state.next_segment(base) else {
        return Due::Later(state.head);
    };
    if retain == 0 {
        return Due::At(next - 1);
    }
    let mut need = retain;
    for (base, info) in state.segments.range(next..) {
        let size = known_bytes(info);
        // The segment's end: where its data ends, and the offset after it.
        let end = match state.next_segment(*base) {
            Some(after) if !info.active => after,
            _ => state.head,
        };
        let at = info.index.partition_point(|point| point.position < need);
        let reached = match info.index.get(at) {
            Some(point) => Some(point.first_offset),
            None => (size >= need).then_some(end),
        };
        // A position at or past `need`, which is above 0, is past the
        // segment's first entry: the offset before it is in the segment.
        if let Some(first) = reached {
            return Due::At(first.saturating_sub(1).max(*base));
        }
        need -= size;
    }
    Due::Later(state.head)
}

/// The last offset of the newest sealed segment that is due to be trimmed
/// with the applied offset at `applied`, keeping `retain` bytes after it: a
/// trim up to `applied` removes the segments up to it. `None` when it would
/// remove nothing.
fn trimmable_last(state: &State, applied: u64, retain: u64) -> Option<u64> {
    let mut last = None;
    for (base, info) in &state.segments {
        if info.active {
            break;
        }
        let Some(next) = state.next_segment(*base) else {
            break;
        };
        match due(state, *base, retain) {
            Due::At(offset) if offset <= applied => last = Some(next - 1),
            _ => break,
        }
    }
    last
}

/// The trimmer: waits until the applied offset reaches where the oldest
/// sealed segment is [`due`] (its last offset, or past it by the bytes to
/// retain; with none sealed, for a seal), runs the application's
/// `before_trim` for the sealed segments due at the applied offset, then
/// has the writer remove them and waits for it to be done. A failed
/// `before_trim` skips the trim until the next change. A seal, a truncate,
/// a trim or the log closing wakes it to look again. It holds the log only
/// between awaits, and stops when the log closes or is gone.
async fn run(log: Weak<Shared>, applied: CommitWatch, wake: Rc<Signal>) {
    loop {
        let seen = wake.generation();
        let target = {
            let Some(shared) = log.upgrade() else {
                return;
            };
            let state = shared.state.borrow();
            if shared.trimmer_stop.get() || state.status != Status::Open {
                return;
            }
            oldest_sealed(&state)
                .map(|(base, last)| (last, due(&state, base, shared.options.retain_size)))
        };
        let Some((last, due)) = target else {
            wake.changed(seen).await;
            continue;
        };
        let at = match due {
            Due::At(at) => at,
            Due::Later(head) => {
                // Not enough bytes after the segment yet: they can only be
                // the entries from the head on, applied. No spinning when
                // the applied offset is past the head already.
                let past = applied.get().map_or(0, |applied| applied.saturating_add(1));
                first_of(applied.reached(head.max(past)), wake.changed(seen)).await;
                continue;
            }
        };
        if !first_of(applied.reached(at), wake.changed(seen)).await {
            continue;
        }
        let (upto, hooks) = {
            let Some(shared) = log.upgrade() else {
                return;
            };
            let state = shared.state.borrow();
            let retain = shared.options.retain_size;
            let upto = applied
                .get()
                .and_then(|applied| trimmable_last(&state, applied, retain));
            (upto, shared.hooks.clone())
        };
        let Some(upto) = upto else {
            continue;
        };
        let seen = wake.generation();
        if hooks.before_trim(upto).await.is_err() {
            let Some(shared) = log.upgrade() else {
                return;
            };
            shared.metrics.before_trim_failed();
            drop(shared);
            if stopping(&log) {
                return;
            }
            // No spinning: the next seal or move of the applied offset.
            let past = applied.get().map_or(0, |applied| applied.saturating_add(1));
            first_of(applied.reached(past), wake.changed(seen)).await;
            continue;
        }
        let seen = {
            let Some(shared) = log.upgrade() else {
                return;
            };
            let mut state = shared.state.borrow_mut();
            if shared.trimmer_stop.get() || state.status != Status::Open {
                return;
            }
            let generation = state.generation;
            state.commands.push_back(Command::AutoTrim {
                before: upto + 1,
                generation,
            });
            drop(state);
            shared.work.notify();
            wake.generation()
        };
        // The writer wakes it once the trim is done.
        wake.changed(seen).await;
        let seen = wake.generation();
        let stuck = {
            let Some(shared) = log.upgrade() else {
                return;
            };
            let state = shared.state.borrow();
            oldest_sealed_last(&state) == Some(last)
        };
        if stuck {
            if stopping(&log) {
                return;
            }
            // The trim removed nothing (a file that can't be removed): it
            // tries again once something changes, never in a loop.
            let past = applied.get().map_or(0, |applied| applied.saturating_add(1));
            first_of(applied.reached(past), wake.changed(seen)).await;
        }
    }
}

/// Whether the trimmer must stop: the log is closing, failed or gone.
///
/// Checked after the generation a wait starts from is read: a close that
/// came before then is seen here, one that comes after wakes the wait. A
/// close is the last wake-up the trimmer gets, so a wait that missed it
/// would never end, and close, which joins the trimmer, with it.
fn stopping(log: &Weak<Shared>) -> bool {
    log.upgrade().is_none_or(|shared| {
        shared.trimmer_stop.get() || shared.state.borrow().status != Status::Open
    })
}

/// Waits for `wanted` or `other`, whichever is first: `true` for `wanted`.
async fn first_of(wanted: impl Future<Output = ()>, other: impl Future<Output = ()>) -> bool {
    let mut wanted = pin!(wanted);
    let mut other = pin!(other);
    poll_fn(|cx| {
        if wanted.as_mut().poll(cx).is_ready() {
            return Poll::Ready(true);
        }
        if other.as_mut().poll(cx).is_ready() {
            return Poll::Ready(false);
        }
        Poll::Pending
    })
    .await
}

#[cfg(test)]
#[path = "../tests/write/trimmer.rs"]
mod tests;
