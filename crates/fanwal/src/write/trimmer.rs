use std::rc::{Rc, Weak};

use crate::log::CommitSource;
use crate::state::{Command, Shared, Status};

/// Starts an automatic trim once a segment is sealed, when the log has a
/// `Commit` and no automatic trim is in flight. It runs in a task of its own
/// (see [`run`]), so the writer goes on writing.
pub(crate) fn segment_sealed(shared: &Rc<Shared>) {
    // A closing log has let go of its `Commit`: it starts no trim.
    let Some(commit) = shared
        .options
        .commit
        .clone()
        .filter(|commit| !commit.is_released())
    else {
        return;
    };
    let generation = {
        let mut state = shared.state.borrow_mut();
        if state.auto_trim {
            return;
        }
        state.auto_trim = true;
        state.generation
    };
    let task = compio::runtime::spawn(run(Rc::downgrade(shared), commit, generation));
    // `auto_trim` was clear: the task before this one has finished.
    *shared.trimmer.borrow_mut() = Some(task);
}

/// An automatic trim: asks the commit offset, finds the sealed segments
/// wholly at or below it, runs the application's hook, then has the writer
/// trim them, unless the log was truncated, reset or closed meanwhile. It
/// holds the log only between awaits.
async fn run(log: Weak<Shared>, commit: CommitSource, generation: u64) {
    let committed = commit.offset().await;
    let Some(shared) = log.upgrade() else {
        return;
    };
    let before = {
        let mut state = shared.state.borrow_mut();
        let point = committed.and_then(|committed| state.trim_point(committed.saturating_add(1)));
        match point {
            Some(point)
                if state.status == Status::Open
                    && state.generation == generation
                    && !commit.is_released() =>
            {
                point
            }
            _ => {
                state.auto_trim = false;
                return;
            }
        }
    };
    drop(shared);
    let hook = commit.before_trim(before - 1).await;
    let Some(shared) = log.upgrade() else {
        return;
    };
    let mut state = shared.state.borrow_mut();
    if hook.is_err() || state.status != Status::Open || commit.is_released() {
        state.auto_trim = false;
        drop(state);
        if hook.is_err() {
            shared.metrics.before_trim_failed();
        }
        return;
    }
    state
        .commands
        .push_back(Command::AutoTrim { before, generation });
    drop(state);
    shared.work.notify();
}

#[cfg(test)]
#[path = "../tests/write/trimmer.rs"]
mod tests;
