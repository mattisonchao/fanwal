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
    /// A segment of the Go WAL's format before V1 (`<base>.txn`), read only,
    /// with its base offset.
    V0Segment(u64),
    /// Its index (`<base>.idx`), with the segment's base offset.
    V0Index(u64),
    /// The V2 segment a reset made at this base offset, waiting for the old
    /// segments to go before it is named (`reset-<base>.seg`). Once it
    /// exists, the reset is decided: opening the log finishes it.
    Reset(u64),
    /// The same for a V1 segment (`reset-<base>.pending`): a name the Go
    /// WAL doesn't list.
    V1Reset(u64),
    /// A V1 reset's segment under the name fanwal 0.6 and 0.7 gave it
    /// (`reset-<base>.txnx`), which a crash may have left: opening the log
    /// finishes the reset as for [`FileName::V1Reset`].
    OldV1Reset(u64),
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

/// The path of the V2 segment a reset makes at `base` before the old
/// segments are gone (see [`FileName::Reset`]).
#[must_use]
pub fn reset_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("reset-{base:020}.seg"))
}

/// The path of the V1 segment a reset makes at `base` before the old
/// segments are gone (see [`FileName::V1Reset`]). It doesn't end in
/// `.txnx` (or `.txn`): the Go WAL takes every such file for a segment named
/// after its base offset, and fails to open a directory holding one whose
/// name isn't a number.
#[must_use]
pub fn v1_reset_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("reset-{base}.pending"))
}

/// The path fanwal 0.6 and 0.7 gave the segment of a V1 reset (see
/// [`FileName::OldV1Reset`]).
#[must_use]
pub fn old_v1_reset_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("reset-{base}.txnx"))
}

/// The path where a truncate writes back the entries it keeps of the batch
/// it cuts (`cut.seg`), before renaming the file into place. Neither
/// format lists it as a segment, and opening a log removes one left
/// behind: the truncate it belonged to never happened.
#[must_use]
pub fn cut_path(dir: &Path) -> PathBuf {
    dir.join("cut.seg")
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

/// The path of the segment of the format before V1 with `base` offset: the
/// offset in decimal.
#[must_use]
pub fn v0_segment_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base}.txn"))
}

/// The path of the index of the segment of the format before V1 with `base`
/// offset.
#[must_use]
pub fn v0_index_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base}.idx"))
}

/// What the file `name` is, or `None` for a file that isn't a log's.
#[must_use]
pub fn parse_file_name(name: &str) -> Option<FileName> {
    if let Some(stem) = name.strip_suffix(".seg") {
        let (kind, digits): (fn(u64) -> FileName, &str) =
            if let Some(digits) = stem.strip_prefix("free-") {
                (FileName::Spare, digits)
            } else if let Some(digits) = stem.strip_prefix("reset-") {
                (FileName::Reset, digits)
            } else {
                (FileName::Segment, stem)
            };
        if digits.len() != 20 {
            return None;
        }
        return Some(kind(decimal(digits)?));
    }
    let (stem, extension) = name.rsplit_once('.')?;
    if let Some(digits) = stem.strip_prefix("reset-") {
        let base = decimal(digits)?;
        return match extension {
            "pending" => Some(FileName::V1Reset(base)),
            "txnx" => Some(FileName::OldV1Reset(base)),
            _ => None,
        };
    }
    let base = decimal(stem)?;
    match extension {
        "txnx" => Some(FileName::V1Segment(base)),
        "idxx" => Some(FileName::V1Index(base)),
        "txn" => Some(FileName::V0Segment(base)),
        "idx" => Some(FileName::V0Index(base)),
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
