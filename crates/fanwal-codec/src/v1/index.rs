use crate::v2::record::mask;

/// The size of an index file's header: the CRC of the positions.
pub const INDEX_HEADER_SIZE: usize = 4;

/// Why an index file can't be used. The index is then rebuilt from the
/// segment.
#[must_use]
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    /// Shorter than its header.
    #[error("the index file is shorter than its header")]
    TooShort,
    /// A header and no position.
    #[error("the index file holds no entry")]
    Empty,
    /// The CRC doesn't match the positions.
    #[error("the index file's CRC doesn't match")]
    Checksum,
    /// Not a whole number of positions.
    #[error("the index file isn't a whole number of positions")]
    Length,
}

/// The index file for `positions`: each entry's position in the segment as
/// a big-endian `u32`, in offset order, after their CRC.
#[must_use]
pub fn encode_index(positions: &[u8]) -> Vec<u8> {
    let mut file = Vec::with_capacity(INDEX_HEADER_SIZE + positions.len());
    file.extend_from_slice(&mask(crc32c::crc32c(positions)).to_be_bytes());
    file.extend_from_slice(positions);
    file
}

/// The positions in an index file, after checking its CRC.
///
/// # Errors
///
/// [`IndexError`] when the file can't be used.
pub fn decode_index(file: &[u8]) -> Result<&[u8], IndexError> {
    let Some((header, positions)) = file.split_at_checked(INDEX_HEADER_SIZE) else {
        return Err(IndexError::TooShort);
    };
    if positions.is_empty() {
        return Err(IndexError::Empty);
    }
    let stored = u32::from_be_bytes(header.try_into().expect("four bytes"));
    if mask(crc32c::crc32c(positions)) != stored {
        return Err(IndexError::Checksum);
    }
    Ok(positions)
}

/// The position of the `entry`-th record in `positions`, or `None` past the
/// last.
#[must_use]
pub fn index_position(positions: &[u8], entry: usize) -> Option<u32> {
    let at = entry.checked_mul(4)?;
    let bytes = positions.get(at..at.checked_add(4)?)?;
    Some(u32::from_be_bytes(bytes.try_into().expect("four bytes")))
}

#[cfg(test)]
#[path = "../tests/v1/index.rs"]
mod tests;
