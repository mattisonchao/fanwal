use crate::v2::record::{FragmentKind, HEADER_SIZE, block_remaining, fragment_crc, unmask};

/// A fragment that fits the chain.
#[non_exhaustive]
#[derive(Clone, Copy, Debug)]
pub struct Fragment<'a> {
    /// Where the fragment sits in its record.
    pub kind: FragmentKind,
    /// The fragment's part of the record.
    pub payload: &'a [u8],
    /// The bytes the fragment takes, header included.
    pub size: usize,
    /// The chain value after this fragment.
    pub crc: u32,
}

/// Why there is no fragment at a position.
#[allow(
    clippy::exhaustive_enums,
    reason = "every way the data can end is listed"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// A zeroed header: nothing was written here.
    Zero,
    /// A header with another log number: data left from the file's previous
    /// use.
    Stale,
    /// A header or payload that doesn't fit the chain: a torn write, or
    /// corruption.
    Corrupt,
    /// The bytes given stop before the fragment does.
    Incomplete,
}

/// What [`next_fragment`] found.
#[allow(clippy::exhaustive_enums, reason = "a position holds one of these")]
#[derive(Clone, Copy, Debug)]
pub enum Step<'a> {
    /// A fragment.
    Fragment(Fragment<'a>),
    /// Padding at the end of a block: skip this many bytes.
    Padding(usize),
    /// The end of the data.
    End(End),
}

/// Reads the fragment at `position` in a segment with `log_number`, where
/// `bytes` starts at `position` and the chain value is `crc`.
#[must_use]
pub fn next_fragment(bytes: &[u8], position: u64, crc: u32, log_number: u32) -> Step<'_> {
    parse(bytes, position, Some(crc), log_number)
}

/// Reads the fragment at `position` like [`next_fragment`], but takes its
/// stored CRC without checking it: for bytes already checked, or written by
/// this process. The header is still checked.
#[must_use]
pub fn next_fragment_unchecked(bytes: &[u8], position: u64, log_number: u32) -> Step<'_> {
    parse(bytes, position, None, log_number)
}

/// `crc`: the chain value to check the fragment against, if any.
fn parse(bytes: &[u8], position: u64, crc: Option<u32>, log_number: u32) -> Step<'_> {
    let left = block_remaining(position);
    if left <= HEADER_SIZE {
        return Step::Padding(left);
    }
    let Some(header) = bytes.get(..HEADER_SIZE) else {
        return Step::End(End::Incomplete);
    };
    if header.iter().all(|byte| *byte == 0) {
        return Step::End(End::Zero);
    }
    let stored = u32::from_le_bytes(header[0..4].try_into().expect("four bytes"));
    let length = usize::from(u16::from_le_bytes(
        header[4..6].try_into().expect("two bytes"),
    ));
    let kind = header[6];
    let number = u32::from_le_bytes(header[7..11].try_into().expect("four bytes"));
    if number != log_number {
        return Step::End(End::Stale);
    }
    let Some(kind) = FragmentKind::from_byte(kind) else {
        return Step::End(End::Corrupt);
    };
    if length > left - HEADER_SIZE {
        return Step::End(End::Corrupt);
    }
    let Some(payload) = bytes.get(HEADER_SIZE..HEADER_SIZE + length) else {
        return Step::End(End::Incomplete);
    };
    let actual = unmask(stored);
    if let Some(crc) = crc
        && fragment_crc(crc, kind, log_number, payload) != actual
    {
        return Step::End(End::Corrupt);
    }
    Step::Fragment(Fragment {
        kind,
        payload,
        size: HEADER_SIZE + length,
        crc: actual,
    })
}

#[cfg(test)]
#[path = "../../tests/v2/record/reader.rs"]
mod tests;
