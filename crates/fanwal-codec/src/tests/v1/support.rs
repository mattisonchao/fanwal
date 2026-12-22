//! The golden V1 files, shared by the record and index tests.

use crate::v1::HEADER_SIZE;

/// A segment and its index written by the Go WAL's codec: 17 records after
/// a previous CRC of `0x0a1b2c3d`, then a zeroed header.
pub(crate) const GOLDEN_SEGMENT: &[u8] = include_bytes!("../../../testdata/v1/0.txnx");
pub(crate) const GOLDEN_INDEX: &[u8] = include_bytes!("../../../testdata/v1/0.idxx");
pub(crate) const GOLDEN_SEED: u32 = 0x0a1b_2c3d;
pub(crate) const GOLDEN_SIZES: [usize; 17] = [
    1, 2, 3, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, 255, 256, 1024, 4096,
];

/// The payload of golden record `record`, `size` bytes long.
pub(crate) fn golden_payload(record: usize, size: usize) -> Vec<u8> {
    (0..size)
        .map(|at| u8::try_from((record * 31 + at) % 251).unwrap())
        .collect()
}

/// The golden records' positions, as the index holds them.
pub(crate) fn golden_positions() -> Vec<u8> {
    let mut positions = Vec::new();
    let mut at = 0;
    for size in GOLDEN_SIZES {
        positions.extend_from_slice(&u32::try_from(at).unwrap().to_be_bytes());
        at += HEADER_SIZE + size;
    }
    positions
}
