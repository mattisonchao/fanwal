use crate::state::Status;

/// Whether a log takes appends: [`Log::status`](crate::Log::status).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LogStatus {
    /// The log takes appends and commands.
    Open,
    /// A write or sync of the log's files failed and stopped the log:
    /// appends, truncates, resets, trims and cursors past what was durable
    /// fail with [`Error::Failed`](crate::Error::Failed); entries already
    /// durable can still be read. Reopen the log to go on.
    ///
    /// What stops the log: a failed write or sync while writing a batch of
    /// appends (with a segment roll-over, its directory sync and, in V1,
    /// the sealed segment's index), a failed
    /// [`truncate`](crate::Log::truncate) or [`reset`](crate::Log::reset),
    /// or a failed last write in [`close`](crate::Log::close). The call
    /// that saw the failure got [`Error::Io`](crate::Error::Io) or
    /// [`Error::Failed`](crate::Error::Failed). A failed
    /// [`trim`](crate::Log::trim) doesn't stop the log.
    Failed,
    /// The log was closed or deleted.
    Closed,
}

impl From<Status> for LogStatus {
    fn from(status: Status) -> LogStatus {
        match status {
            Status::Open => LogStatus::Open,
            Status::Failed => LogStatus::Failed,
            Status::Closed => LogStatus::Closed,
        }
    }
}

#[cfg(test)]
#[path = "../tests/log/status.rs"]
mod tests;
