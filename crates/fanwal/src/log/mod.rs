//! The log's handle and how it is made: [`Log`], its builder and segment
//! [`Format`], the future an append returns, and opening (recovery).

mod append;
mod builder;
mod format;
mod handle;
mod open;
mod recover;

pub use append::Append;
pub use builder::LogBuilder;
pub(crate) use builder::Options;
pub(crate) use format::CommitOffset;
pub use format::Format;
pub use handle::Log;
