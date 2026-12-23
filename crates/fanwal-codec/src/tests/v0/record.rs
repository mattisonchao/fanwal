use super::*;
use crate::v0::test_support::{GOLDEN_SEGMENT, GOLDEN_SIZES, golden_payload};

#[test]
fn golden_segment_reads_back() {
    let mut at = 0;
    for (record, size) in GOLDEN_SIZES.into_iter().enumerate() {
        let Step::Record(read) = next_record(&GOLDEN_SEGMENT[at..]) else {
            panic!("record {record} reads back");
        };
        assert_eq!(read.payload, golden_payload(record, size).as_slice());
        assert_eq!(read.size, HEADER_SIZE + size);
        assert_eq!((read.previous, read.crc), (0, 0), "no CRC in V0");
        at += read.size;
    }
    assert!(
        matches!(next_record(&GOLDEN_SEGMENT[at..]), Step::End),
        "a zeroed header ends the data"
    );
    assert_eq!(at + HEADER_SIZE, GOLDEN_SEGMENT.len(), "nothing after it");
}

#[test]
fn a_cut_header_or_payload_continues() {
    assert!(matches!(next_record(&[]), Step::Continues(HEADER_SIZE)));
    assert!(matches!(
        next_record(&[0, 0, 0]),
        Step::Continues(HEADER_SIZE)
    ));
    assert!(matches!(
        next_record(&[0, 0, 0, 3, b'a']),
        Step::Continues(7)
    ));
    let Step::Record(read) = next_record(&[0, 0, 0, 3, b'a', b'b', b'c', 9]) else {
        panic!("a whole record reads");
    };
    assert_eq!(read.payload, b"abc");
    assert_eq!(read.size, 7);
}

#[test]
fn a_huge_size_continues_past_any_buffer() {
    let Step::Continues(total) = next_record(&[0xff, 0xff, 0xff, 0xff, 1, 2]) else {
        panic!("continues");
    };
    assert_eq!(total, 0xffff_ffff + HEADER_SIZE, "the whole record's size");
}

#[test]
fn a_zero_size_is_the_end() {
    assert!(matches!(next_record(&[0, 0, 0, 0, 1, 2]), Step::End));
}
