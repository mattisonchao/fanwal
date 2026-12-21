use std::path::{Path, PathBuf};

/// What a file in a log's directory is.
#[allow(
    clippy::exhaustive_enums,
    reason = "a log's directory holds only these"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileName {
    /// A segment, with its base offset.
    Segment(u64),
    /// A spare kept for reuse, with the base offset it last had.
    Spare(u64),
}

/// The path of the segment with `base` offset: the offset zero-padded to 20
/// digits, so names sort in offset order.
#[must_use]
pub fn segment_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.seg"))
}

/// The path of a spare that was the segment with `base` offset.
#[must_use]
pub fn spare_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("free-{base:020}.seg"))
}

/// What the file `name` is, or `None` for a file that isn't a log's.
#[must_use]
pub fn parse_file_name(name: &str) -> Option<FileName> {
    let stem = name.strip_suffix(".seg")?;
    let (spare, digits) = match stem.strip_prefix("free-") {
        Some(digits) => (true, digits),
        None => (false, stem),
    };
    if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let base = digits.parse().ok()?;
    Some(if spare {
        FileName::Spare(base)
    } else {
        FileName::Segment(base)
    })
}
