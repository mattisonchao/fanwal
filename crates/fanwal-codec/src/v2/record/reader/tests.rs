use super::*;
use crate::v2::record::test_support::{frame, payload, read_all};
use crate::v2::record::{BLOCK_SIZE, RecordWriter, chain_seed, mask};

/// A header with `kind` byte, `length` and `log`, and a CRC that
/// fits no payload.
fn header(kind: u8, length: u16, log: u32) -> Vec<u8> {
    let mut header = Vec::new();
    header.extend_from_slice(&mask(chain_seed(log)).to_le_bytes());
    header.extend_from_slice(&length.to_le_bytes());
    header.push(kind);
    header.extend_from_slice(&log.to_le_bytes());
    header
}

#[test]
fn a_fragment_reports_its_kind_payload_size_and_chain_value() {
    let bytes = frame(3, &[b"hello"]);
    let Step::Fragment(fragment) = next_fragment(&bytes, 0, chain_seed(3), 3) else {
        panic!("the first fragment reads");
    };
    assert_eq!(fragment.kind, FragmentKind::Full);
    assert_eq!(fragment.payload, b"hello");
    assert_eq!(fragment.size, HEADER_SIZE + 5);
    assert_eq!(
        fragment.crc,
        fragment_crc(chain_seed(3), FragmentKind::Full, 3, b"hello")
    );
}

#[test]
fn zeroed_data_ends_the_log() {
    let mut out = frame(3, &[b"one"]);
    out.resize(out.len() + 64, 0);
    let (records, end) = read_all(&out, 3);
    assert_eq!(records, vec![b"one".to_vec()]);
    assert_eq!(end, End::Zero);
}

#[test]
fn bytes_that_stop_inside_a_fragment_are_incomplete() {
    let bytes = frame(2, &[b"payload"]);
    for cut in [0, 1, HEADER_SIZE - 1, HEADER_SIZE, bytes.len() - 1] {
        assert_eq!(
            read_all(&bytes[..cut], 2).1,
            End::Incomplete,
            "the bytes stop after {cut} of {}",
            bytes.len()
        );
    }
}

#[test]
fn a_flipped_byte_breaks_the_chain() {
    let out = frame(3, &[b"first", b"second", b"third"]);
    let second = HEADER_SIZE + 5;
    // The stored CRC, the length and the payload.
    for at in [second, second + 4, second + HEADER_SIZE] {
        let mut flipped = out.clone();
        flipped[at] ^= 1;
        let (records, end) = read_all(&flipped, 3);
        assert_eq!(records, vec![b"first".to_vec()], "byte {at} flipped");
        assert_eq!(end, End::Corrupt, "byte {at} flipped");
    }
}

#[test]
fn another_log_number_is_stale() {
    let old = frame(1, &[b"old data"]);
    let (records, end) = read_all(&old, 2);
    assert!(records.is_empty(), "nothing of log 1 reads in log 2");
    assert_eq!(end, End::Stale);
}

#[test]
fn reordered_records_break_the_chain() {
    let mut writer = RecordWriter::new(9);
    let mut first = Vec::new();
    writer.write(b"aaaa", &mut first);
    let mut second = Vec::new();
    writer.write(b"bbbb", &mut second);
    let mut swapped = second.clone();
    swapped.extend_from_slice(&first);
    let (records, end) = read_all(&swapped, 9);
    assert!(records.is_empty(), "the second record can't come first");
    assert_eq!(end, End::Corrupt);
}

#[test]
fn a_repeated_record_breaks_the_chain() {
    let mut out = frame(9, &[b"once"]);
    let copy = out.clone();
    out.extend_from_slice(&copy);
    let (records, end) = read_all(&out, 9);
    assert_eq!(records, vec![b"once".to_vec()], "the copy doesn't read");
    assert_eq!(end, End::Corrupt);
}

#[test]
fn a_stale_fragment_after_a_rewrite_breaks_the_chain() {
    // The segment held one, two-old, three. It was cut after `one` and
    // `two-new`, as long as `two-old`, was written over it: `three` is
    // still there, chained to `two-old`.
    let old = frame(4, &[b"one", b"two-old", b"three"]);
    let new = frame(4, &[b"one", b"two-new"]);
    let mut bytes = new.clone();
    bytes.extend_from_slice(&old[new.len()..]);
    let (records, end) = read_all(&bytes, 4);
    assert_eq!(records, vec![b"one".to_vec(), b"two-new".to_vec()]);
    assert_eq!(end, End::Corrupt, "three follows two-old, not two-new");
}

#[test]
fn a_missing_middle_fragment_breaks_the_chain() {
    let mut out = frame(4, &[&payload(3 * BLOCK_SIZE, 4)]);
    // Replace the second block (a middle fragment) with the third.
    let third = out[2 * BLOCK_SIZE..3 * BLOCK_SIZE].to_vec();
    out[BLOCK_SIZE..2 * BLOCK_SIZE].copy_from_slice(&third);
    let (records, end) = read_all(&out, 4);
    assert!(records.is_empty(), "the record lost a fragment");
    assert_eq!(end, End::Corrupt);
}

#[test]
fn a_torn_tail_is_incomplete() {
    let mut out = frame(5, &[b"kept", &payload(500, 5)]);
    out.truncate(out.len() - 10);
    let (records, end) = read_all(&out, 5);
    assert_eq!(records, vec![b"kept".to_vec()]);
    assert_eq!(end, End::Incomplete);
}

#[test]
fn an_unknown_kind_is_corrupt() {
    for kind in [5, 0xff] {
        let bytes = header(kind, 0, 6);
        assert!(
            matches!(
                next_fragment(&bytes, 0, chain_seed(6), 6),
                Step::End(End::Corrupt)
            ),
            "kind byte {kind}"
        );
    }
}

#[test]
fn a_length_past_the_block_is_corrupt() {
    let fits = u16::try_from(BLOCK_SIZE - HEADER_SIZE).unwrap();
    let mut bytes = header(1, fits + 1, 6);
    bytes.resize(2 * BLOCK_SIZE, 1);
    assert!(
        matches!(
            next_fragment(&bytes, 0, chain_seed(6), 6),
            Step::End(End::Corrupt)
        ),
        "a fragment can't cross the block boundary"
    );
    // Near a block's end, less fits.
    let at = (BLOCK_SIZE - 100) as u64;
    let bytes = header(1, 90, 6);
    assert!(matches!(
        next_fragment(&bytes, at, chain_seed(6), 6),
        Step::End(End::Corrupt)
    ));
}

#[test]
fn a_block_tail_too_small_for_a_header_is_padding() {
    let junk = [0xaa; HEADER_SIZE];
    for left in 1..=HEADER_SIZE {
        let at = (BLOCK_SIZE - left) as u64;
        assert!(
            matches!(next_fragment(&junk, at, 0, 1), Step::Padding(skip) if skip == left),
            "{left} bytes left in the block are skipped, whatever they hold"
        );
    }
    let at = (BLOCK_SIZE - HEADER_SIZE - 1) as u64;
    assert!(
        !matches!(next_fragment(&junk, at, 0, 1), Step::Padding(_)),
        "a header and one byte fit"
    );
}

#[test]
fn reading_resumes_from_a_fragment_in_a_later_block() {
    let mut writer = RecordWriter::new(7);
    let mut out = Vec::new();
    writer.write(&payload(BLOCK_SIZE + 10, 7), &mut out);
    let crc = writer.crc();
    let at = writer.position();
    writer.write(b"later", &mut out);
    let start = usize::try_from(at).unwrap();
    let Step::Fragment(fragment) = next_fragment(&out[start..], at, crc, 7) else {
        panic!("the record after a split one reads from its own position");
    };
    assert_eq!(fragment.payload, b"later");
}

#[test]
fn unchecked_reads_take_the_stored_chain_value_without_checking_it() {
    let bytes = frame(3, &[b"hello"]);
    let Step::Fragment(checked) = next_fragment(&bytes, 0, chain_seed(3), 3) else {
        panic!("the fragment reads");
    };
    let Step::Fragment(unchecked) = next_fragment_unchecked(&bytes, 0, 3) else {
        panic!("the fragment reads unchecked");
    };
    assert_eq!(
        (
            unchecked.kind,
            unchecked.payload,
            unchecked.size,
            unchecked.crc
        ),
        (checked.kind, checked.payload, checked.size, checked.crc)
    );
    let mut flipped = bytes.clone();
    flipped[HEADER_SIZE] ^= 1;
    assert!(matches!(
        next_fragment(&flipped, 0, chain_seed(3), 3),
        Step::End(End::Corrupt)
    ));
    assert!(
        matches!(next_fragment_unchecked(&flipped, 0, 3), Step::Fragment(_)),
        "the payload isn't checked"
    );
    assert!(
        matches!(next_fragment_unchecked(&bytes, 0, 4), Step::End(End::Stale)),
        "the header still is"
    );
}
