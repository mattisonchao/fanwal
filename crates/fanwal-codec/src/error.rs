use crate::v2::record::FragmentKind;

/// What can be wrong with encoded data.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// A fragment can't follow the ones before it.
    #[error("a {kind:?} fragment can't follow {}", if *partial { "a partial record" } else { "a complete record" })]
    OutOfOrder {
        /// The fragment's kind.
        kind: FragmentKind,
        /// Whether a record had been started.
        partial: bool,
    },
    /// A batch payload is malformed.
    #[error("malformed batch: {0}")]
    Batch(&'static str),
}
