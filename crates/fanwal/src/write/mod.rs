//! The write path: the one writer coroutine, which owns the segment being
//! written and runs every change to the files in order, and beside it the
//! trimmer, which has it trim what the application applied, and the next
//! segment file it makes ready.

mod next;
mod trimmer;
mod writer;

pub(crate) use trimmer::start as start_trimmer;
pub(crate) use writer::{Resume, Writer, supervise};
