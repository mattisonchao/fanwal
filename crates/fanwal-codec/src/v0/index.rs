use crate::v1::IndexError;

/// The index file for `positions`: each entry's position in the segment as
/// a big-endian `u32`, in offset order, with no header.
#[must_use]
pub fn encode_index(positions: &[u8]) -> Vec<u8> {
    positions.to_vec()
}

/// The positions in an index file. They read as V1's, with
/// [`v1::index_position`](crate::v1::index_position).
///
/// # Errors
///
/// [`IndexError::Empty`] for an empty file, [`IndexError::Length`] for one
/// that isn't a whole number of positions: the index is then rebuilt from
/// the segment.
pub fn decode_index(file: &[u8]) -> Result<&[u8], IndexError> {
    if file.is_empty() {
        return Err(IndexError::Empty);
    }
    if !file.len().is_multiple_of(4) {
        return Err(IndexError::Length);
    }
    Ok(file)
}

#[cfg(test)]
#[path = "../tests/v0/index.rs"]
mod tests;
