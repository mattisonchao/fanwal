use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::task::Poll;

use crate::log::CommitWatch;
use crate::state::{Command, Shared, Signal, State, Status};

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

/// The last offset of the oldest sealed segment, the one a trim removes
/// first; `None` while no segment is sealed.
fn oldest_sealed_last(state: &State) -> Option<u64> {
    let (base, info) = state.segments.iter().next()?;
    if info.active {
        return None;
    }
    state.next_segment(*base).map(|next| next - 1)
}

/// The trimmer: waits until the applied offset reaches the last offset of
/// the oldest sealed segment (with none sealed, for a seal), then has the
/// writer remove the sealed segments wholly at or below the applied offset,
/// and waits for it to be done. A seal, a truncate, a trim or the log
/// closing wakes it to look again. It holds the log only between awaits,
/// and stops when the log closes or is gone.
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
            oldest_sealed_last(&state)
        };
        let Some(last) = target else {
            wake.changed(seen).await;
            continue;
        };
        if !first_of(applied.reached(last), wake.changed(seen)).await {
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
            state.commands.push_back(Command::AutoTrim { generation });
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
            // The trim removed nothing (a file that can't be removed): it
            // tries again once something changes, never in a loop.
            let past = applied.get().map_or(0, |applied| applied.saturating_add(1));
            first_of(applied.reached(past), wake.changed(seen)).await;
        }
    }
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
