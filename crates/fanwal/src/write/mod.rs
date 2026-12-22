//! The write path: the one writer coroutine, which owns the segment being
//! written and runs every change to the files in order, and the automatic
//! trims a sealed segment starts, which run beside it.

mod trimmer;
mod writer;

pub(crate) use writer::{Resume, Writer};
