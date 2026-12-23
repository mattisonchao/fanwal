use crate::v1::{Record, Step};

/// The size of a record header: the payload size, a big-endian `u32`.
pub const HEADER_SIZE: usize = 4;

/// Reads the record at the start of `bytes`. A V0 record has no CRC: its
/// [`Record::previous`] and [`Record::crc`] are 0, and it never returns
/// [`Step::Corrupt`].
#[must_use]
pub fn next_record(bytes: &[u8]) -> Step<'_> {
    let Some(header) = bytes.first_chunk::<HEADER_SIZE>() else {
        return Step::Continues(HEADER_SIZE);
    };
    let size = u32::from_be_bytes(*header);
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
    Step::Record(Record {
        payload,
        size: total,
        previous: 0,
        crc: 0,
    })
}

#[cfg(test)]
#[path = "../tests/v0/record.rs"]
mod tests;
