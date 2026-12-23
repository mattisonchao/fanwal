use super::*;
use crate::v0::test_support::{GOLDEN_INDEX, GOLDEN_SIZES, golden_positions};
use crate::v1::index_position;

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
        Some(u32::try_from(crate::v0::HEADER_SIZE + 1).unwrap()),
        "the second record follows the first's header and byte"
    );
    assert_eq!(index_position(positions, GOLDEN_SIZES.len()), None);
}

#[test]
fn bad_index_files_are_refused() {
    assert_eq!(decode_index(&[]), Err(IndexError::Empty));
    assert_eq!(decode_index(&[0, 0, 0]), Err(IndexError::Length));
    assert_eq!(decode_index(&[0, 0, 0, 0, 1]), Err(IndexError::Length));
    assert_eq!(decode_index(&[0, 0, 0, 7]), Ok(&[0, 0, 0, 7][..]));
}
