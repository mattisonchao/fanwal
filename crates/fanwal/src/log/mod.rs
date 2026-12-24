//! The log's handle and how it is made: [`Log`], its builder, segment
//! [`Format`], the [`Permits`] and [`Buffer`] logs take memory from, the
//! application's [`Commit`], the future an append returns, what opening
//! found ([`Recovery`]), the [`CommitWatch`]es it reads, its [`LogStatus`] and
//! [`WeakLog`] handle, and opening (recovery).

mod append;
mod buffer;
mod builder;
mod commit;
mod format;
mod handle;
mod open;
mod permits;
mod recover;
mod recovery;
mod remove;
mod status;
mod watch;
mod weak;

pub use append::Append;
pub use buffer::{Buffer, BufferBuilder};
pub use builder::LogBuilder;
pub(crate) use builder::Options;
pub use commit::Commit;
pub(crate) use commit::CommitSource;
pub use format::Format;
pub use handle::Log;
pub use permits::Permits;
pub use recovery::Recovery;
pub use remove::remove;
pub(crate) use remove::remove_leftovers;
pub use status::LogStatus;
pub use watch::CommitWatch;
pub(crate) use watch::Watches;
pub use weak::WeakLog;
