use crate::v2::record::mask;

/// The size of a record header: payload size, previous CRC and CRC, each a
/// big-endian `u32`.
pub const HEADER_SIZE: usize = 12;

/// The CRC of a record holding `payload` after a record whose CRC is
/// `previous`. The CRC-32C continues from `previous` and is stored masked.
#[must_use]
pub fn checksum(previous: u32, payload: &[u8]) -> u32 {
    mask(crc32c::crc32c_append(previous, payload))
}

/// Appends the record holding `payload` after a record whose CRC is
/// `previous`, and returns its CRC.
///
/// # Panics
///
/// If `payload` is 4 GiB or larger.
pub fn encode(previous: u32, payload: &[u8], out: &mut Vec<u8>) -> u32 {
    let size = u32::try_from(payload.len()).expect("a V1 record is smaller than 4 GiB");
    let crc = checksum(previous, payload);
    out.extend_from_slice(&size.to_be_bytes());
    out.extend_from_slice(&previous.to_be_bytes());
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(payload);
    crc
}

/// A record whose CRC checks out.
#[non_exhaustive]
#[derive(Clone, Copy, Debug)]
pub struct Record<'a> {
    /// The payload: the entry.
    pub payload: &'a [u8],
    /// The bytes the record takes, header included.
    pub size: usize,
    /// The CRC stored as the previous record's.
    pub previous: u32,
    /// The record's CRC.
    pub crc: u32,
}

/// What [`next_record`] found.
#[allow(clippy::exhaustive_enums, reason = "a position holds one of these")]
#[derive(Clone, Copy, Debug)]
pub enum Step<'a> {
    /// A record.
    Record(Record<'a>),
    /// A header with size 0: the end of the data.
    End,
    /// The bytes given stop before the record does, which takes this many
    /// bytes in all.
    Continues(usize),
    /// The CRC doesn't match the payload.
    Corrupt,
}

/// Reads the record at the start of `bytes`. The CRC is checked against the
/// previous CRC the record stores, not against the record before it.
#[must_use]
pub fn next_record(bytes: &[u8]) -> Step<'_> {
    parse(bytes, true)
}

/// Reads the record at the start of `bytes` without checking its CRC: for
/// bytes already checked, or written by this process. Never returns
/// [`Step::Corrupt`].
#[must_use]
pub fn next_record_unchecked(bytes: &[u8]) -> Step<'_> {
    parse(bytes, false)
}

fn parse(bytes: &[u8], verify: bool) -> Step<'_> {
    let Some(header) = bytes.get(..HEADER_SIZE) else {
        return Step::Continues(HEADER_SIZE);
    };
    let word = |at: usize| u32::from_be_bytes(header[at..at + 4].try_into().expect("four bytes"));
    let size = word(0);
    if size == 0 {
        return Step::End;
    }
    let total = usize::try_from(size)
        .ok()
        .and_then(|size| size.checked_add(HEADER_SIZE))
        .unwrap_or(usize::MAX);
    let Some(payload) = bytes.get(HEADER_SIZE..total) else {
        return Step::Continues(total);
    };
    let (previous, crc) = (word(4), word(8));
    if verify && checksum(previous, payload) != crc {
        return Step::Corrupt;
    }
    Step::Record(Record {
        payload,
        size: total,
        previous,
        crc,
    })
}

#[cfg(test)]
#[path = "../tests/v1/record.rs"]
mod tests;
