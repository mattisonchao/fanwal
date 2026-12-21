use super::*;

/// A segment and its index written by the Go WAL's codec: 17 records after
/// a previous CRC of `0x0a1b2c3d`, then a zeroed header.
const GOLDEN_SEGMENT: &[u8] = include_bytes!("../../testdata/v1/0.txnx");
const GOLDEN_INDEX: &[u8] = include_bytes!("../../testdata/v1/0.idxx");
const GOLDEN_SEED: u32 = 0x0a1b_2c3d;
const GOLDEN_SIZES: [usize; 17] = [
    1, 2, 3, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, 255, 256, 1024, 4096,
];

fn golden_payload(record: usize, size: usize) -> Vec<u8> {
    (0..size)
        .map(|at| u8::try_from((record * 31 + at) % 251).unwrap())
        .collect()
}

#[test]
fn golden_segment_and_index() {
    let mut segment = Vec::new();
    let mut positions = Vec::new();
    let mut crc = GOLDEN_SEED;
    for (record, size) in GOLDEN_SIZES.into_iter().enumerate() {
        let position = u32::try_from(segment.len()).unwrap();
        positions.extend_from_slice(&position.to_be_bytes());
        crc = encode(crc, &golden_payload(record, size), &mut segment);
    }
    segment.resize(segment.len() + HEADER_SIZE, 0);
    assert_eq!(segment, GOLDEN_SEGMENT, "the segment's bytes match Go's");
    assert_eq!(
        encode_index(&positions),
        GOLDEN_INDEX,
        "the index matches Go's"
    );
}

#[test]
fn golden_segment_reads_back() {
    let positions = decode_index(GOLDEN_INDEX).unwrap();
    let mut at = 0;
    let mut previous = GOLDEN_SEED;
    for (record, size) in GOLDEN_SIZES.into_iter().enumerate() {
        let position = index_position(positions, record).unwrap();
        assert_eq!(position as usize, at);
        let Step::Record(read) = next_record(&GOLDEN_SEGMENT[at..]) else {
            panic!("record {record} reads back");
        };
        assert_eq!(read.payload, golden_payload(record, size).as_slice());
        assert_eq!(read.previous, previous, "the chain continues");
        previous = read.crc;
        at += read.size;
    }
    assert!(index_position(positions, GOLDEN_SIZES.len()).is_none());
    assert!(matches!(next_record(&GOLDEN_SEGMENT[at..]), Step::End));
}

#[test]
fn damaged_records_are_told_apart() {
    let mut bytes = Vec::new();
    let crc = encode(7, b"hello", &mut bytes);
    assert_eq!(crc, checksum(7, b"hello"));
    assert!(matches!(
        next_record(&bytes[..5]),
        Step::Continues(HEADER_SIZE)
    ));
    assert!(matches!(next_record(&bytes[..14]), Step::Continues(17)));
    let mut flipped = bytes.clone();
    flipped[15] ^= 1;
    assert!(matches!(next_record(&flipped), Step::Corrupt));
    assert!(matches!(next_record(&[0; 12]), Step::End));
}

#[test]
fn bad_index_files_are_refused() {
    assert_eq!(decode_index(&[1, 2]), Err(IndexError::TooShort));
    assert_eq!(decode_index(&encode_index(&[])), Err(IndexError::Empty));
    let mut index = encode_index(&[0, 0, 0, 0, 0, 0, 0, 20]);
    assert_eq!(decode_index(&index), Ok(&[0, 0, 0, 0, 0, 0, 0, 20][..]));
    index[7] ^= 1;
    assert_eq!(decode_index(&index), Err(IndexError::Checksum));
}
