use super::*;

/// Reads every record from `bytes`, a segment from position 0, until the data
/// ends. Returns the records and how the data ended.
fn read_all(bytes: &[u8], log: u32) -> (Vec<Vec<u8>>, End) {
    let mut records = Vec::new();
    let mut assembler = RecordAssembler::new();
    let mut position = 0u64;
    let mut crc = chain_seed(log);
    loop {
        let at = usize::try_from(position).unwrap();
        match next_fragment(&bytes[at.min(bytes.len())..], position, crc, log) {
            Step::Padding(skip) => position += skip as u64,
            Step::Fragment(fragment) => {
                position += fragment.size as u64;
                crc = fragment.crc;
                if assembler.push(fragment.kind, fragment.payload).unwrap() {
                    records.push(assembler.take());
                }
            }
            Step::End(end) => return (records, end),
        }
    }
}

fn payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i % 251).unwrap() ^ seed)
        .collect()
}

#[test]
fn mask_round_trips() {
    for crc in [0, 1, 0xdead_beef, u32::MAX] {
        assert_eq!(unmask(mask(crc)), crc);
    }
}

#[test]
fn varint_round_trips() {
    for value in [0, 1, 127, 128, 300, u64::from(u32::MAX), u64::MAX] {
        let mut out = Vec::new();
        encode_varint(value, &mut out);
        assert_eq!(decode_varint(&out), Some((value, out.len())));
    }
    assert_eq!(decode_varint(&[0x80]), None);
    assert_eq!(decode_varint(&[0xff; 11]), None);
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
        assert!(predicted <= RecordWriter::max_encoded_len(record.len()));
        assert_eq!(writer.position(), out.len() as u64);
        expected.push(record);
    }
    let (records, end) = read_all(&out, 7);
    assert_eq!(records, expected);
    assert_eq!(end, End::Incomplete);
}

#[test]
fn block_tails_are_padded() {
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
            .all(|b| *b == 0)
    );
    let (records, _) = read_all(&out, 1);
    assert_eq!(records.len(), 2);
    assert_eq!(records[1], b"next");
}

#[test]
fn zeroed_data_ends_the_log() {
    let mut writer = RecordWriter::new(3);
    let mut out = Vec::new();
    writer.write(b"one", &mut out);
    out.resize(out.len() + 64, 0);
    let (records, end) = read_all(&out, 3);
    assert_eq!(records, vec![b"one".to_vec()]);
    assert_eq!(end, End::Zero);
}

#[test]
fn a_flipped_byte_breaks_the_chain() {
    let mut writer = RecordWriter::new(3);
    let mut out = Vec::new();
    writer.write(b"first", &mut out);
    let second = out.len();
    writer.write(b"second", &mut out);
    writer.write(b"third", &mut out);
    out[second + HEADER_SIZE] ^= 1;
    let (records, end) = read_all(&out, 3);
    assert_eq!(records, vec![b"first".to_vec()]);
    assert_eq!(end, End::Corrupt);
}

#[test]
fn another_log_number_is_stale() {
    let mut old = Vec::new();
    RecordWriter::new(1).write(b"old data", &mut old);
    let (records, end) = read_all(&old, 2);
    assert!(records.is_empty());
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
    assert!(records.is_empty());
    assert_eq!(end, End::Corrupt);
}

#[test]
fn a_missing_middle_fragment_breaks_the_chain() {
    let mut writer = RecordWriter::new(4);
    let mut out = Vec::new();
    writer.write(&payload(3 * BLOCK_SIZE, 4), &mut out);
    // Replace the second block (a middle fragment) with the third.
    let third = out[2 * BLOCK_SIZE..3 * BLOCK_SIZE].to_vec();
    out[BLOCK_SIZE..2 * BLOCK_SIZE].copy_from_slice(&third);
    let (records, end) = read_all(&out, 4);
    assert!(records.is_empty());
    assert_eq!(end, End::Corrupt);
}

#[test]
fn a_torn_tail_is_incomplete() {
    let mut writer = RecordWriter::new(5);
    let mut out = Vec::new();
    writer.write(b"kept", &mut out);
    writer.write(&payload(500, 5), &mut out);
    out.truncate(out.len() - 10);
    let (records, end) = read_all(&out, 5);
    assert_eq!(records, vec![b"kept".to_vec()]);
    assert_eq!(end, End::Incomplete);
}

#[test]
fn resume_continues_the_chain() {
    let mut writer = RecordWriter::new(6);
    let mut out = Vec::new();
    writer.write(b"before", &mut out);
    let mut resumed = RecordWriter::resume(6, writer.position(), writer.crc());
    resumed.write(b"after", &mut out);
    let (records, _) = read_all(&out, 6);
    assert_eq!(records, vec![b"before".to_vec(), b"after".to_vec()]);
}

#[test]
fn fragments_out_of_order_are_rejected() {
    let mut assembler = RecordAssembler::new();
    assert!(assembler.push(FragmentKind::Middle, b"x").is_err());
    assert!(!assembler.push(FragmentKind::First, b"x").unwrap());
    assert!(assembler.push(FragmentKind::Full, b"y").is_err());
    assert!(!assembler.is_partial());
}

#[test]
fn batches_round_trip() {
    let mut batch = BatchBuilder::new(40);
    let entries: Vec<Vec<u8>> = (0..5).map(|i| payload(i * 70, 1)).collect();
    for entry in &entries {
        batch.push(entry);
    }
    assert_eq!(batch.len(), 5);
    assert_eq!(batch.last_offset(), Some(44));
    let payload = batch.finish().to_vec();
    assert_eq!(payload.len(), batch.payload_len(5));
    let decoded = decode_batch(&payload).unwrap();
    assert_eq!(decoded.first_offset, 40);
    let read: Vec<Vec<u8>> = decoded
        .entries
        .iter()
        .map(|range| payload[range.clone()].to_vec())
        .collect();
    assert_eq!(read, entries);
}

#[test]
fn split_batches_keep_their_offsets() {
    let mut batch = BatchBuilder::new(10);
    for i in 0..6u8 {
        batch.push(&[i; 3]);
    }
    assert_eq!(batch.entry_bytes(), 18);
    let mut rest = batch.split_off(2);
    assert_eq!(batch.entry_bytes(), 6);
    assert_eq!(rest.entry_bytes(), 12);
    assert_eq!(batch.len(), 2);
    assert_eq!(rest.first_offset(), 12);
    assert_eq!(rest.len(), 4);
    let head = decode_batch(batch.finish()).unwrap();
    assert_eq!(head.entries.len(), 2);
    let tail_payload = rest.finish().to_vec();
    let tail = decode_batch(&tail_payload).unwrap();
    assert_eq!(tail.first_offset, 12);
    assert_eq!(&tail_payload[tail.entries[0].clone()], &[2u8; 3]);
}

#[test]
fn malformed_batches_are_rejected() {
    assert!(decode_batch(&[0; 4]).is_err());
    let mut batch = BatchBuilder::new(0);
    batch.push(b"entry");
    let mut payload = batch.finish().to_vec();
    payload.pop();
    assert!(decode_batch(&payload).is_err());
    payload.extend_from_slice(b"yy");
    assert!(decode_batch(&payload).is_err());
}
