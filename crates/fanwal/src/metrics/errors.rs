use crate::error::Error;
use crate::metrics::defs::{Def, ERROR_TYPE};
use crate::metrics::{Counter, Meter};

/// The values of `error.type`, one for each kind of [`Error`]: a short,
/// fixed set, as OpenTelemetry asks of it.
const ERROR_TYPES: [&str; 14] = [
    "trimmed",
    "out_of_range",
    "entry_too_large",
    "failed",
    "closed",
    "no_runtime",
    "invalid_option",
    "corrupt",
    "io",
    "unsupported_format",
    "below_commit",
    "disk_full",
    "write_failed",
    "out_of_order",
];

/// Where `error`'s kind is in [`ERROR_TYPES`].
fn error_type(error: &Error) -> usize {
    match error {
        Error::Trimmed { .. } => 0,
        Error::OutOfRange { .. } => 1,
        Error::EntryTooLarge { .. } => 2,
        Error::Failed(_) => 3,
        Error::Closed => 4,
        Error::NoRuntime => 5,
        Error::InvalidOption { .. } => 6,
        Error::Corrupt { .. } => 7,
        Error::Io(_) => 8,
        Error::UnsupportedFormat { .. } => 9,
        Error::BelowCommit { .. } => 10,
        Error::DiskFull => 11,
        Error::WriteFailed(_) => 12,
        Error::OutOfOrder { .. } => 13,
    }
}

/// A counter for each value of `error.type`, all made at once so that every
/// series is there, at zero, before anything fails.
#[derive(Debug)]
pub(crate) struct Errors([Counter; ERROR_TYPES.len()]);

impl Errors {
    pub(crate) fn new(meter: &Meter, def: &Def) -> Errors {
        Errors(ERROR_TYPES.map(|kind| meter.counter(def, &[(ERROR_TYPE, kind)])))
    }

    /// Counts one `error`.
    pub(crate) fn count(&self, error: &Error) {
        self.0[error_type(error)].add(1);
    }
}

#[cfg(test)]
#[path = "../tests/metrics/errors.rs"]
mod tests;
