use fanwal_codec::{BLOCK_SIZE, HEADER_SIZE};

use super::*;

#[test]
fn an_end_marker_is_a_header_where_one_fits() {
    let block = BLOCK_SIZE as u64;
    assert_eq!(end_marker_len(0), HEADER_SIZE);
    assert_eq!(end_marker_len(100), HEADER_SIZE);
    assert_eq!(end_marker_len(3 * block), HEADER_SIZE, "a block's start");
    assert_eq!(
        end_marker_len(block - HEADER_SIZE as u64 - 1),
        HEADER_SIZE,
        "a header and one byte fit"
    );
}

#[test]
fn an_end_marker_spans_padding_into_the_next_block() {
    let block = BLOCK_SIZE as u64;
    for left in 1..=HEADER_SIZE {
        assert_eq!(
            end_marker_len(block - left as u64),
            left + HEADER_SIZE,
            "{left} bytes of padding, then the next block's first header"
        );
    }
}
