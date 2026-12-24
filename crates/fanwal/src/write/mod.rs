//! The write path: the one writer coroutine, which owns the segment being
//! written and runs every change to the files in order, and the automatic
//! trims a sealed segment starts and the next segment file it makes ready,
//! which run beside it.

mod next;
mod trimmer;
mod writer;

pub(crate) use writer::{Resume, Writer, supervise};
