//! The write path: the one writer coroutine, which owns the segment being
//! written and runs every change to the files in order.

mod writer;

pub(crate) use writer::{Resume, Writer};
