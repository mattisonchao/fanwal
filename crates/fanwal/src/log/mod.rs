//! The log's handle and how it is made: [`Log`], its builder, segment
//! [`Format`], the [`Cache`] several logs can share, the application's
//! [`Commit`], the future an append returns, what opening
//! found ([`Recovery`]), the [`CommitWatch`]es it reads, its [`LogStatus`] and
//! [`WeakLog`] handle, and opening (recovery).

mod append;
mod builder;
mod cache;
mod commit;
mod format;
mod handle;
mod open;
mod recover;
mod recovery;
mod remove;
mod status;
mod watch;
mod weak;

pub use append::Append;
pub use builder::LogBuilder;
pub(crate) use builder::Options;
pub use cache::Cache;
pub use commit::Commit;
pub(crate) use commit::CommitSource;
pub use format::Format;
pub use handle::Log;
pub use recovery::Recovery;
pub use remove::remove;
pub(crate) use remove::remove_leftovers;
pub use status::LogStatus;
pub use watch::CommitWatch;
pub(crate) use watch::Watches;
pub use weak::WeakLog;
