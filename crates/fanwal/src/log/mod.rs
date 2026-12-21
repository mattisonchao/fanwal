//! The log's handle and how it is made: [`Log`], its builder, the future an
//! append returns, and opening (recovery).

mod append;
mod builder;
mod handle;
mod open;

pub use append::Append;
pub use builder::LogBuilder;
pub(crate) use builder::Options;
pub use handle::Log;
