//! What every handle of a log shares: the state, the cache, and the signals
//! between the writer coroutine, appends and cursors.

mod checksums;
mod clock;
mod shared;
mod signal;

pub(crate) use checksums::Checksums;
pub(crate) use clock::now;
pub(crate) use shared::{
    Command, Dropped, IndexPoint, Joined, Pending, SegmentInfo, Shared, State, Status, Storage,
};
pub(crate) use signal::{Reply, Signal};
