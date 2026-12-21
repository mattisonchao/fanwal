use super::*;
use crate::v1::test_support::{GOLDEN_INDEX, GOLDEN_SIZES, golden_positions};

#[test]
fn golden_index_is_encoded_byte_for_byte() {
    assert_eq!(
        encode_index(&golden_positions()),
        GOLDEN_INDEX,
        "the index matches Go's"
    );
}

#[test]
fn golden_index_reads_back() {
    let positions = decode_index(GOLDEN_INDEX).unwrap();
    assert_eq!(positions, golden_positions().as_slice());
    assert_eq!(index_position(positions, 0), Some(0));
    assert_eq!(
        index_position(positions, 1),
        Some(u32::try_from(crate::v1::HEADER_SIZE + 1).unwrap()),
        "the second record follows the first's header and byte"
    );
    assert_eq!(index_position(positions, GOLDEN_SIZES.len()), None);
}

#[test]
fn bad_index_files_are_refused() {
    assert_eq!(decode_index(&[]), Err(IndexError::TooShort));
    assert_eq!(decode_index(&[1, 2]), Err(IndexError::TooShort));
    assert_eq!(decode_index(&encode_index(&[])), Err(IndexError::Empty));
}

#[test]
fn a_crc_mismatch_is_refused() {
    let positions = [0, 0, 0, 0, 0, 0, 0, 20];
    let index = encode_index(&positions);
    assert_eq!(decode_index(&index), Ok(&positions[..]));
    for at in 0..index.len() {
        let mut flipped = index.clone();
        flipped[at] ^= 0x10;
        assert_eq!(
            decode_index(&flipped),
            Err(IndexError::Checksum),
            "byte {at} flipped, in the CRC or a position"
        );
    }
    let mut longer = index.clone();
    longer.extend_from_slice(&[0, 0, 0, 40]);
    assert_eq!(
        decode_index(&longer),
        Err(IndexError::Checksum),
        "a position appended after the CRC was taken"
    );
}

#[test]
fn index_position_stops_at_the_last_whole_position() {
    let positions = [0, 0, 0, 1, 0, 0, 0, 2, 0, 0];
    assert_eq!(index_position(&positions, 0), Some(1));
    assert_eq!(index_position(&positions, 1), Some(2));
    assert_eq!(
        index_position(&positions, 2),
        None,
        "two bytes are no position"
    );
    assert_eq!(index_position(&positions, usize::MAX), None, "no overflow");
}
