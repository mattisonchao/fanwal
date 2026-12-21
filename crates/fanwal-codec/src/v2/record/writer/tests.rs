use super::*;
use crate::v2::record::test_support::{payload, read_all};
use crate::v2::record::{End, Step, next_fragment};

/// The kinds of the fragments in `bytes`, a segment with `log` from
/// position 0.
fn kinds(bytes: &[u8], log: u32) -> Vec<FragmentKind> {
    let mut kinds = Vec::new();
    let mut position = 0usize;
    let mut crc = chain_seed(log);
    loop {
        match next_fragment(
            &bytes[position.min(bytes.len())..],
            position as u64,
            crc,
            log,
        ) {
            Step::Padding(skip) => position += skip,
            Step::Fragment(fragment) => {
                kinds.push(fragment.kind);
                position += fragment.size;
                crc = fragment.crc;
            }
            Step::End(_) => return kinds,
        }
    }
}

#[test]
fn records_round_trip_across_blocks() {
    let sizes = [
        0,
        1,
        100,
        BLOCK_SIZE - HEADER_SIZE,
        BLOCK_SIZE,
        3 * BLOCK_SIZE + 7,
        5,
    ];
    let mut writer = RecordWriter::new(7);
    let mut out = Vec::new();
    let mut expected = Vec::new();
    for (index, size) in sizes.iter().enumerate() {
        let record = payload(*size, u8::try_from(index).unwrap());
        let before = out.len();
        let predicted = writer.encoded_len(record.len());
        writer.write(&record, &mut out);
        assert_eq!(
            out.len() - before,
            predicted,
            "encoded_len for {size} bytes"
        );
        assert_eq!(
            writer.position(),
            out.len() as u64,
            "the writer's position follows the bytes written"
        );
        expected.push(record);
    }
    let (records, end) = read_all(&out, 7);
    assert_eq!(records, expected, "every record reads back whole");
    assert_eq!(end, End::Incomplete, "the bytes stop after the last record");
}

#[test]
fn a_record_split_across_blocks_is_first_middle_last() {
    let mut writer = RecordWriter::new(2);
    let mut out = Vec::new();
    writer.write(&payload(2 * BLOCK_SIZE, 2), &mut out);
    assert_eq!(
        kinds(&out, 2),
        [
            FragmentKind::First,
            FragmentKind::Middle,
            FragmentKind::Last
        ],
        "two blocks of payload need a fragment in each of three blocks"
    );

    let mut out = Vec::new();
    RecordWriter::new(2).write(&payload(BLOCK_SIZE, 2), &mut out);
    assert_eq!(kinds(&out, 2), [FragmentKind::First, FragmentKind::Last]);
}

#[test]
fn a_record_that_fills_its_block_exactly_is_one_fragment() {
    let mut writer = RecordWriter::new(3);
    let mut out = Vec::new();
    writer.write(&payload(BLOCK_SIZE - HEADER_SIZE, 3), &mut out);
    assert_eq!(out.len(), BLOCK_SIZE);
    assert_eq!(kinds(&out, 3), [FragmentKind::Full]);
    assert_eq!(block_remaining(writer.position()), BLOCK_SIZE);
}

#[test]
fn an_empty_record_is_a_header_alone() {
    let mut writer = RecordWriter::new(4);
    let mut out = Vec::new();
    writer.write(b"", &mut out);
    assert_eq!(out.len(), HEADER_SIZE);
    let (records, end) = read_all(&out, 4);
    assert_eq!(
        records,
        vec![Vec::<u8>::new()],
        "an empty record reads back"
    );
    assert_eq!(end, End::Incomplete);
}

#[test]
fn the_header_holds_crc_length_kind_and_log_number() {
    let log = 0x0102_0304;
    let mut out = Vec::new();
    RecordWriter::new(log).write(b"abc", &mut out);
    let crc = fragment_crc(chain_seed(log), FragmentKind::Full, log, b"abc");
    assert_eq!(&out[0..4], &mask(crc).to_le_bytes(), "the masked CRC");
    assert_eq!(&out[4..6], &3u16.to_le_bytes(), "the payload length");
    assert_eq!(out[6], FragmentKind::Full.as_byte(), "the kind");
    assert_eq!(&out[7..11], &log.to_le_bytes(), "the log number");
    assert_eq!(&out[11..], b"abc");
}

#[test]
fn block_tails_too_small_for_a_header_are_padded() {
    // Leave exactly HEADER_SIZE bytes in the first block: the next record
    // must start in the second block.
    let mut writer = RecordWriter::new(1);
    let mut out = Vec::new();
    writer.write(&payload(BLOCK_SIZE - 2 * HEADER_SIZE, 1), &mut out);
    assert_eq!(block_remaining(writer.position()), HEADER_SIZE);
    writer.write(b"next", &mut out);
    assert_eq!(out.len(), BLOCK_SIZE + HEADER_SIZE + 4);
    assert!(
        out[BLOCK_SIZE - HEADER_SIZE..BLOCK_SIZE]
            .iter()
            .all(|b| *b == 0),
        "the block's last {HEADER_SIZE} bytes are zero padding"
    );
    let (records, _) = read_all(&out, 1);
    assert_eq!(records.len(), 2);
    assert_eq!(records[1], b"next");
}

#[test]
fn a_block_tail_one_byte_past_a_header_holds_a_fragment() {
    let mut writer = RecordWriter::new(1);
    let mut out = Vec::new();
    writer.write(&payload(BLOCK_SIZE - 2 * HEADER_SIZE - 1, 1), &mut out);
    assert_eq!(block_remaining(writer.position()), HEADER_SIZE + 1);
    writer.write(b"xy", &mut out);
    assert_eq!(
        out.len(),
        BLOCK_SIZE + HEADER_SIZE + 1,
        "one payload byte at the block's end, the other in the next block"
    );
    let (records, _) = read_all(&out, 1);
    assert_eq!(records[1], b"xy");
    assert_eq!(
        kinds(&out, 1),
        [FragmentKind::Full, FragmentKind::First, FragmentKind::Last]
    );
}

#[test]
fn encoded_len_is_exact_and_bounded_wherever_the_writer_is() {
    let sizes = [
        0,
        1,
        10,
        BLOCK_SIZE - HEADER_SIZE,
        BLOCK_SIZE,
        2 * BLOCK_SIZE + 3,
    ];
    let block = BLOCK_SIZE as u64;
    for start in (block - 2 * HEADER_SIZE as u64 - 2)..=block + 1 {
        for size in sizes {
            let mut writer = RecordWriter::resume(5, start, chain_seed(5));
            let predicted = writer.encoded_len(size);
            let mut out = Vec::new();
            writer.write(&payload(size, 5), &mut out);
            assert_eq!(out.len(), predicted, "{size} bytes written at {start}");
            assert!(
                predicted <= RecordWriter::max_encoded_len(size),
                "{size} bytes at {start} take {predicted}, more than the maximum"
            );
            assert_eq!(writer.position(), start + predicted as u64);
        }
    }
}

#[test]
fn resume_continues_the_chain() {
    let mut writer = RecordWriter::new(6);
    let mut out = Vec::new();
    writer.write(b"before", &mut out);
    let mut resumed = RecordWriter::resume(6, writer.position(), writer.crc());
    assert_eq!(resumed.log_number(), 6);
    resumed.write(b"after", &mut out);
    let (records, _) = read_all(&out, 6);
    assert_eq!(records, vec![b"before".to_vec(), b"after".to_vec()]);
}

#[test]
fn a_new_writer_starts_at_zero_with_the_seed() {
    let writer = RecordWriter::new(8);
    assert_eq!(writer.position(), 0);
    assert_eq!(writer.crc(), chain_seed(8));
    assert_eq!(writer.log_number(), 8);
}
