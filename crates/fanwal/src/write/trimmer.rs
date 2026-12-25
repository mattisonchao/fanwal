use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::task::Poll;

use crate::log::{CommitSubscription, CommitWatch};
use crate::state::{Command, Shared, Signal, State, Status};

/// Starts the log's trimmer: one task for the log's life, which trims the
/// sealed segments the application has applied (see [`run`]).
pub(crate) fn start(shared: &Rc<Shared>, applied: CommitWatch) {
    let task = compio::runtime::spawn(run(
        Rc::downgrade(shared),
        applied.subscribe(),
        shared.trimmer_wake.clone(),
    ));
    *shared.trimmer.borrow_mut() = Some(task);
}

/// The last offset of the oldest sealed segment, the one a trim removes
/// first; `None` while no segment is sealed.
fn oldest_sealed_last(state: &State) -> Option<u64> {
    let (base, info) = state.segments.iter().next()?;
    if info.active {
        return None;
    }
    state.next_segment(*base).map(|next| next - 1)
}

/// The last offset of the newest sealed segment whose entries are all at
/// or below `applied`: a trim up to `applied` removes the segments up to
/// it. `None` when it would remove nothing.
fn trimmable_last(state: &State, applied: u64) -> Option<u64> {
    let mut last = None;
    for (base, info) in &state.segments {
        if info.active {
            break;
        }
        match state.next_segment(*base) {
            Some(next) if next - 1 <= applied => last = Some(next - 1),
            _ => break,
        }
    }
    last
}

/// The trimmer: waits until the applied offset reaches the last offset of
/// the oldest sealed segment (with none sealed, for a seal), runs the
/// application's `before_trim` for the sealed segments wholly at or below
/// it, then has the writer remove them and waits for it to be done. A
/// failed `before_trim` skips the trim until the next change. A seal, a
/// truncate, a trim or the log closing wakes it to look again. It holds
/// the log only between awaits, and stops when the log closes or is gone.
async fn run(log: Weak<Shared>, mut applied: CommitSubscription, wake: Rc<Signal>) {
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
            oldest_sealed_last(&state)
        };
        let Some(last) = target else {
            wake.changed(seen).await;
            continue;
        };
        if !first_of(applied.wait(last), wake.changed(seen)).await {
            continue;
        }
        let (upto, hooks) = {
            let Some(shared) = log.upgrade() else {
                return;
            };
            let state = shared.state.borrow();
            let upto = applied
                .get()
                .and_then(|applied| trimmable_last(&state, applied));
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
            first_of(applied.wait(past), wake.changed(seen)).await;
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
            first_of(applied.wait(past), wake.changed(seen)).await;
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
