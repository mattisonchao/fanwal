use std::path::{Path, PathBuf};

/// What a file in a log's directory is.
#[allow(
    clippy::exhaustive_enums,
    reason = "a log's directory holds only these"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileName {
    /// A V2 segment, with its base offset.
    Segment(u64),
    /// A V2 spare kept for reuse, with the base offset it last had.
    Spare(u64),
    /// A V1 segment (`<base>.txnx`), with its base offset.
    V1Segment(u64),
    /// A V1 segment's index (`<base>.idxx`), with the segment's base offset.
    V1Index(u64),
    /// A segment or index of the format before V1 (`.txn`, `.idx`), which
    /// fanwal doesn't read.
    BeforeV1(u64),
}

/// The path of the V2 segment with `base` offset: the offset zero-padded to
/// 20 digits, so names sort in offset order.
#[must_use]
pub fn segment_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.seg"))
}

/// The path of a V2 spare that was the segment with `base` offset.
#[must_use]
pub fn spare_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("free-{base:020}.seg"))
}

/// The path of the next segment file, made ready ahead of time while it
/// waits to be named after its base offset (`next.seg`). Neither format
/// lists it as a segment, and opening a log removes one left behind.
#[must_use]
pub fn next_path(dir: &Path) -> PathBuf {
    dir.join("next.seg")
}

/// The path of the V1 segment with `base` offset: the offset in decimal.
#[must_use]
pub fn v1_segment_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base}.txnx"))
}

/// The path of the index of the V1 segment with `base` offset.
#[must_use]
pub fn v1_index_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base}.idxx"))
}

/// What the file `name` is, or `None` for a file that isn't a log's.
#[must_use]
pub fn parse_file_name(name: &str) -> Option<FileName> {
    if let Some(stem) = name.strip_suffix(".seg") {
        let (spare, digits) = match stem.strip_prefix("free-") {
            Some(digits) => (true, digits),
            None => (false, stem),
        };
        if digits.len() != 20 {
            return None;
        }
        let base = decimal(digits)?;
        return Some(if spare {
            FileName::Spare(base)
        } else {
            FileName::Segment(base)
        });
    }
    let (stem, extension) = name.rsplit_once('.')?;
    let base = decimal(stem)?;
    match extension {
        "txnx" => Some(FileName::V1Segment(base)),
        "idxx" => Some(FileName::V1Index(base)),
        "txn" | "idx" => Some(FileName::BeforeV1(base)),
        _ => None,
    }
}

fn decimal(digits: &str) -> Option<u64> {
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

#[cfg(test)]
#[path = "../tests/file/name.rs"]
mod tests;
