/// The size of a block. Fragments never cross a block boundary.
pub const BLOCK_SIZE: usize = 32 * 1024;

/// The size of a fragment header: masked CRC (4 bytes), payload length (2),
/// kind (1) and log number (4), all little-endian.
pub const HEADER_SIZE: usize = 11;

/// Added to a rotated CRC when it is stored, so that a CRC computed over data
/// that itself holds CRCs doesn't degenerate.
const MASK_DELTA: u32 = 0xa282_ead8;

/// Where a fragment sits in its record.
#[allow(
    clippy::exhaustive_enums,
    reason = "the format has exactly these four kinds"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FragmentKind {
    /// The whole record.
    Full,
    /// The first fragment of a record split across blocks.
    First,
    /// A fragment between the first and the last.
    Middle,
    /// The last fragment of a split record.
    Last,
}

impl FragmentKind {
    /// The kind stored as `byte`, or `None` for a byte no kind uses.
    #[must_use]
    pub fn from_byte(byte: u8) -> Option<FragmentKind> {
        match byte {
            1 => Some(FragmentKind::Full),
            2 => Some(FragmentKind::First),
            3 => Some(FragmentKind::Middle),
            4 => Some(FragmentKind::Last),
            _ => None,
        }
    }

    /// The byte this kind is stored as. Zero is never a kind: a zeroed header
    /// is the end of the data.
    #[must_use]
    pub fn as_byte(self) -> u8 {
        match self {
            FragmentKind::Full => 1,
            FragmentKind::First => 2,
            FragmentKind::Middle => 3,
            FragmentKind::Last => 4,
        }
    }
}

/// The form a CRC is stored in.
#[must_use]
pub fn mask(crc: u32) -> u32 {
    crc.rotate_right(15).wrapping_add(MASK_DELTA)
}

/// The CRC a stored value stands for; the inverse of [`mask`].
#[must_use]
pub fn unmask(masked: u32) -> u32 {
    masked.wrapping_sub(MASK_DELTA).rotate_left(15)
}

/// The log number of the segment whose first entry is `base_offset`: its
/// lowest 32 bits.
#[must_use]
pub fn log_number(base_offset: u64) -> u32 {
    #[allow(
        clippy::cast_possible_truncation,
        reason = "the log number is the low 32 bits by definition"
    )]
    let number = base_offset as u32;
    number
}

/// The CRC chain's starting value in the segment with `log_number`.
#[must_use]
pub fn chain_seed(log_number: u32) -> u32 {
    crc32c::crc32c(&log_number.to_le_bytes())
}

/// The CRC of a fragment, continuing the chain from `previous`. It covers the
/// kind, the log number and the payload.
#[must_use]
pub fn fragment_crc(previous: u32, kind: FragmentKind, log_number: u32, payload: &[u8]) -> u32 {
    let crc = crc32c::crc32c_append(previous, &[kind.as_byte()]);
    let crc = crc32c::crc32c_append(crc, &log_number.to_le_bytes());
    crc32c::crc32c_append(crc, payload)
}

/// The bytes left in the block that holds `position`, counting from it.
#[must_use]
pub fn block_remaining(position: u64) -> usize {
    let in_block = usize::try_from(position % BLOCK_SIZE as u64)
        .expect("a position within a block fits in usize");
    BLOCK_SIZE - in_block
}

#[cfg(test)]
#[path = "../../tests/v2/record/block.rs"]
mod tests;
