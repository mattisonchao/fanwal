//! The log's handle and how it is made: [`Log`], its builder, segment
//! [`Format`] and the application's [`Commit`], the future an append
//! returns, and opening (recovery).

mod append;
mod builder;
mod commit;
mod format;
mod handle;
mod open;
mod recover;

pub use append::{Append, Appended};
pub use builder::LogBuilder;
pub(crate) use builder::Options;
pub use commit::Commit;
pub(crate) use commit::CommitSource;
pub use format::Format;
pub use handle::Log;
