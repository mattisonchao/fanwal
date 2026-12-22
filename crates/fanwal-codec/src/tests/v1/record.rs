use super::*;
use crate::v1::test_support::{GOLDEN_SEED, GOLDEN_SEGMENT, GOLDEN_SIZES, golden_payload};

#[test]
fn golden_segment_is_encoded_byte_for_byte() {
    let mut segment = Vec::new();
    let mut crc = GOLDEN_SEED;
    for (record, size) in GOLDEN_SIZES.into_iter().enumerate() {
        crc = encode(crc, &golden_payload(record, size), &mut segment);
    }
    segment.resize(segment.len() + HEADER_SIZE, 0);
    assert_eq!(segment, GOLDEN_SEGMENT, "the segment's bytes match Go's");
}

#[test]
fn golden_segment_reads_back() {
    let mut at = 0;
    let mut previous = GOLDEN_SEED;
    for (record, size) in GOLDEN_SIZES.into_iter().enumerate() {
        let Step::Record(read) = next_record(&GOLDEN_SEGMENT[at..]) else {
            panic!("record {record} reads back");
        };
        assert_eq!(read.payload, golden_payload(record, size).as_slice());
        assert_eq!(read.previous, previous, "the chain continues");
        assert_eq!(read.size, HEADER_SIZE + size);
        previous = read.crc;
        at += read.size;
    }
    assert!(
        matches!(next_record(&GOLDEN_SEGMENT[at..]), Step::End),
        "a zeroed header ends the data"
    );
}

#[test]
fn encode_lays_out_size_previous_crc_and_payload() {
    let mut bytes = Vec::new();
    let crc = encode(7, b"hello", &mut bytes);
    assert_eq!(crc, checksum(7, b"hello"));
    assert_eq!(&bytes[0..4], &5u32.to_be_bytes(), "the size");
    assert_eq!(&bytes[4..8], &7u32.to_be_bytes(), "the previous CRC");
    assert_eq!(&bytes[8..12], &crc.to_be_bytes(), "the CRC");
    assert_eq!(&bytes[12..], b"hello");
}

#[test]
fn the_checksum_chains_from_the_previous_crc() {
    assert_ne!(checksum(1, b"same"), checksum(2, b"same"));
    assert_ne!(checksum(1, b"same"), checksum(1, b"diff"));
    let mut bytes = Vec::new();
    let first = encode(0, b"one", &mut bytes);
    let second = encode(first, b"two", &mut bytes);
    let Step::Record(read) = next_record(&bytes[HEADER_SIZE + 3..]) else {
        panic!("the second record reads");
    };
    assert_eq!((read.previous, read.crc), (first, second));
}

#[test]
fn a_header_straddling_the_bytes_given_continues() {
    let mut bytes = Vec::new();
    encode(7, b"hello", &mut bytes);
    for cut in 0..HEADER_SIZE {
        assert!(
            matches!(next_record(&bytes[..cut]), Step::Continues(HEADER_SIZE)),
            "{cut} bytes of the header: the header's size is needed"
        );
    }
    for cut in HEADER_SIZE..bytes.len() {
        assert!(
            matches!(next_record(&bytes[..cut]), Step::Continues(17)),
            "{cut} bytes: the whole record's size is needed"
        );
    }
    assert!(matches!(next_record(&bytes), Step::Record(_)));
}

#[test]
fn a_size_past_any_buffer_continues() {
    let mut header = u32::MAX.to_be_bytes().to_vec();
    header.resize(HEADER_SIZE, 0);
    assert!(
        matches!(next_record(&header), Step::Continues(total) if total == u32::MAX as usize + HEADER_SIZE),
        "the largest size is asked for, not refused"
    );
}

#[test]
fn a_flipped_byte_is_corrupt() {
    let mut bytes = Vec::new();
    encode(7, b"hello", &mut bytes);
    // The previous CRC, the CRC and the payload; a flipped size would ask
    // for other bytes.
    for at in [4, 8, 11, 12, 16] {
        let mut flipped = bytes.clone();
        flipped[at] ^= 1;
        assert!(
            matches!(next_record(&flipped), Step::Corrupt),
            "byte {at} flipped"
        );
    }
}

#[test]
fn a_zero_size_ends_the_data_whatever_follows() {
    assert!(matches!(next_record(&[0; HEADER_SIZE]), Step::End));
    let mut header = vec![0; 4];
    header.extend_from_slice(&[0xff; 8]);
    assert!(matches!(next_record(&header), Step::End));
}

#[test]
fn unchecked_reads_take_the_stored_crc_without_checking_it() {
    let mut bytes = Vec::new();
    let crc = encode(7, b"hello", &mut bytes);
    let Step::Record(read) = next_record_unchecked(&bytes) else {
        panic!("a good record reads unchecked");
    };
    assert_eq!(
        (read.payload, read.previous, read.crc),
        (&b"hello"[..], 7, crc)
    );
    bytes[HEADER_SIZE] ^= 1;
    assert!(matches!(next_record(&bytes), Step::Corrupt));
    assert!(
        matches!(next_record_unchecked(&bytes), Step::Record(_)),
        "the payload isn't checked"
    );
    assert!(matches!(
        next_record_unchecked(&bytes[..5]),
        Step::Continues(_)
    ));
}
