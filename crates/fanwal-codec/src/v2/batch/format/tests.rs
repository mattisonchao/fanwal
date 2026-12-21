use super::*;

/// The entries of a decoded `payload`.
fn decoded_entries(payload: &[u8]) -> (u64, Vec<Vec<u8>>) {
    let decoded = decode_batch(payload).unwrap();
    let entries = decoded
        .entries
        .iter()
        .map(|range| payload[range.clone()].to_vec())
        .collect();
    (decoded.first_offset, entries)
}

fn entry(index: usize) -> Vec<u8> {
    (0..index * 70)
        .map(|at| u8::try_from((index + at) % 251).unwrap())
        .collect()
}

#[test]
fn an_empty_batch_is_its_header() {
    let mut batch = BatchBuilder::new(9);
    assert!(batch.is_empty());
    assert_eq!(batch.len(), 0);
    assert_eq!(
        batch.last_offset(),
        None,
        "an empty batch has no last entry"
    );
    assert_eq!(batch.payload_len(0), BATCH_HEADER_SIZE);
    let payload = batch.finish().to_vec();
    assert_eq!(payload.len(), BATCH_HEADER_SIZE);
    assert_eq!(decoded_entries(&payload), (9, Vec::new()));
}

#[test]
fn a_batch_of_one_entry_round_trips() {
    let mut batch = BatchBuilder::new(u64::MAX);
    batch.push(b"only");
    assert_eq!(batch.last_offset(), Some(u64::MAX));
    assert_eq!(batch.entry_bytes(), 4);
    let payload = batch.finish().to_vec();
    assert_eq!(
        payload.len(),
        BATCH_HEADER_SIZE + 1 + 4,
        "header, size, entry"
    );
    assert_eq!(
        decoded_entries(&payload),
        (u64::MAX, vec![b"only".to_vec()])
    );
}

#[test]
fn a_batch_of_many_entries_round_trips() {
    let mut batch = BatchBuilder::new(40);
    let entries: Vec<Vec<u8>> = (0..50).map(entry).collect();
    for entry in &entries {
        batch.push(entry);
    }
    assert_eq!(batch.len(), 50);
    assert_eq!(batch.last_offset(), Some(89));
    assert_eq!(
        batch.entries().collect::<Vec<_>>(),
        entries.iter().map(Vec::as_slice).collect::<Vec<_>>(),
        "the builder lists what was pushed"
    );
    let payload = batch.finish().to_vec();
    assert_eq!(payload.len(), batch.payload_len(50));
    assert_eq!(decoded_entries(&payload), (40, entries));
}

#[test]
fn empty_entries_round_trip() {
    let mut batch = BatchBuilder::new(0);
    batch.push(b"");
    batch.push(b"x");
    batch.push(b"");
    assert_eq!(batch.entry_bytes(), 1);
    let payload = batch.finish().to_vec();
    assert_eq!(
        decoded_entries(&payload).1,
        vec![Vec::new(), b"x".to_vec(), Vec::new()]
    );
}

#[test]
fn payload_len_counts_the_first_entries() {
    let mut batch = BatchBuilder::new(0);
    batch.push(&[1; 3]);
    batch.push(&[2; 200]);
    assert_eq!(batch.payload_len(1), BATCH_HEADER_SIZE + 1 + 3);
    assert_eq!(
        batch.payload_len(2),
        BATCH_HEADER_SIZE + 1 + 3 + 2 + 200,
        "a 200-byte entry takes a two-byte size"
    );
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
    assert_eq!(batch.last_offset(), Some(11));
    assert_eq!(rest.first_offset(), 12);
    assert_eq!(rest.len(), 4);
    assert_eq!(rest.entries().next(), Some(&[2u8; 3][..]));
    let head = batch.finish().to_vec();
    assert_eq!(decoded_entries(&head), (10, vec![vec![0; 3], vec![1; 3]]));
    let tail = rest.finish().to_vec();
    let (first, entries) = decoded_entries(&tail);
    assert_eq!(first, 12);
    assert_eq!(entries, (2..6u8).map(|i| vec![i; 3]).collect::<Vec<_>>());
}

#[test]
fn splitting_off_nothing_or_everything() {
    let mut batch = BatchBuilder::new(5);
    batch.push(b"a");
    batch.push(b"bb");
    let mut none = batch.split_off(2);
    assert!(
        none.is_empty(),
        "splitting after the last entry leaves nothing"
    );
    assert_eq!(none.first_offset(), 7);
    assert_eq!(decoded_entries(none.finish()), (7, Vec::new()));

    let mut all = batch.split_off(0);
    assert!(batch.is_empty());
    assert_eq!(batch.entry_bytes(), 0);
    assert_eq!(all.len(), 2);
    assert_eq!(all.entry_bytes(), 3);
    assert_eq!(
        decoded_entries(all.finish()),
        (5, vec![b"a".to_vec(), b"bb".to_vec()])
    );
}

#[test]
#[should_panic(expected = "split_off(3) of a batch of 2 entries")]
fn splitting_past_the_end_panics() {
    let mut batch = BatchBuilder::new(0);
    batch.push(b"a");
    batch.push(b"b");
    let _rest = batch.split_off(3);
}

#[test]
fn malformed_batches_are_rejected() {
    let mut batch = BatchBuilder::new(0);
    batch.push(b"entry");
    let good = batch.finish().to_vec();

    let short = &good[..BATCH_HEADER_SIZE - 1];
    let mut cut = good.clone();
    cut.pop();
    let mut extra = good.clone();
    extra.extend_from_slice(b"yy");
    let mut no_size = good[..BATCH_HEADER_SIZE].to_vec();
    no_size[8] = 1;
    let mut cut_size = good[..BATCH_HEADER_SIZE].to_vec();
    cut_size[8] = 1;
    cut_size.push(0x80);
    for (case, payload) in [
        ("shorter than the header", short),
        ("the entry is cut short", &cut[..]),
        ("bytes after the last entry", &extra[..]),
        ("no size for the entry", &no_size[..]),
        ("the size is cut short", &cut_size[..]),
    ] {
        assert!(
            matches!(decode_batch(payload), Err(CodecError::Batch(_))),
            "{case}: {payload:?}"
        );
    }
}

#[test]
fn a_huge_entry_count_is_rejected_without_reserving_for_it() {
    let mut payload = vec![0; BATCH_HEADER_SIZE];
    payload[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    payload.extend_from_slice(&[0; 3]);
    assert!(
        matches!(decode_batch(&payload), Err(CodecError::Batch(_))),
        "a count of 2^32 - 1 can't fit in three bytes"
    );
}

#[test]
fn an_entry_size_past_the_payload_is_rejected() {
    let mut payload = vec![0; BATCH_HEADER_SIZE];
    payload[8] = 1;
    encode_varint(u64::MAX, &mut payload);
    assert!(
        matches!(decode_batch(&payload), Err(CodecError::Batch(_))),
        "a size of 2^64 - 1 doesn't overflow the position"
    );
}
