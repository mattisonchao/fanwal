/// Appends `value` to `out` as a variable-length integer: seven bits per
/// byte, low bits first, the high bit set on every byte but the last.
pub fn encode_varint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        #[allow(
            clippy::cast_possible_truncation,
            reason = "masked to seven bits first"
        )]
        out.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    #[allow(clippy::cast_possible_truncation, reason = "below 0x80 here")]
    out.push(value as u8);
}

/// Reads a variable-length integer from the start of `bytes`. Returns the
/// value and the bytes it took, or `None` when `bytes` ends inside it or it
/// doesn't fit in 64 bits.
#[must_use]
pub fn decode_varint(bytes: &[u8]) -> Option<(u64, usize)> {
    let mut value = 0u64;
    for (index, byte) in bytes.iter().enumerate().take(10) {
        let bits = u64::from(byte & 0x7f);
        let shift = 7 * index;
        if shift == 63 && bits > 1 {
            return None;
        }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            return Some((value, index + 1));
        }
    }
    None
}

#[cfg(test)]
#[path = "../../tests/v2/batch/varint.rs"]
mod tests;
