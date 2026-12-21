use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// The bytes of the entry with `offset`: the offset, then a pattern that
/// follows from it, `size` bytes in all (at least 8).
pub(crate) fn entry(offset: u64, size: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(size.max(8));
    bytes.extend_from_slice(&offset.to_le_bytes());
    bytes.extend((8..size).map(|i| (offset as usize).wrapping_add(i).to_le_bytes()[0]));
    bytes
}

/// Whether `bytes` are the entry with `offset`.
pub(crate) fn is_entry(offset: u64, bytes: &[u8]) -> bool {
    bytes.len() >= 8 && *bytes == *entry(offset, bytes.len())
}

/// A fresh directory under `dir` for one run.
pub(crate) fn run_dir(dir: &Path, name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    dir.join(format!("{name}-{}-{nanos}", std::process::id()))
}

/// A pseudo-random number from the clock, for crash timing.
pub(crate) fn jitter(bound: u64) -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.subsec_nanos());
    let mixed = u64::from(nanos).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (mixed >> 32) % bound.max(1)
}

/// Percentile `p` (0 to 100) of sorted `values`.
pub(crate) fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "an index into a short vector"
    )]
    let at = ((sorted.len() - 1) as f64 * p / 100.0).round() as usize;
    sorted[at]
}
