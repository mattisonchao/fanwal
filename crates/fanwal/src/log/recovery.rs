/// What [`open`](crate::LogBuilder::open) found on disk and did.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recovery {
    /// The offset the next entry gets.
    pub head: u64,
    /// The bytes of the last segment after its last intact entry that open
    /// discarded and zeroed: a damaged tail past the quorum commit offset.
    /// 0 when nothing was discarded.
    pub dropped_bytes: u64,
    /// Whether the directory held no log, and open created it.
    pub created: bool,
}
