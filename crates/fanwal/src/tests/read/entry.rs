use std::rc::Rc;

use fanwal_cache::{Chunk, ChunkKey};

use super::*;

fn chunk(bytes: &[u8]) -> Storage {
    Storage::Chunk(Rc::new(Chunk::from_vec(
        ChunkKey::new(0, 0),
        bytes.to_vec(),
    )))
}

#[test]
fn an_entry_is_its_range_of_the_storage() {
    let entry = Entry::new(EntryMeta::new(42, None), chunk(b"headerpayloadtail"), 6..13);
    assert_eq!(entry.offset(), 42, "the offset it was made with");
    assert_eq!(&*entry, b"payload", "only its range of the chunk");
    assert_eq!(entry.as_ref(), b"payload", "as_ref is the same bytes");
    assert_eq!(entry.len(), 7, "slice methods come through deref");
}

#[test]
fn an_entry_carries_its_v1_checksums() {
    let v1 = Entry::new(EntryMeta::new(0, Some((0xbeef, 0xfeed))), chunk(b"x"), 0..1);
    assert_eq!(v1.meta().checksum, Some(0xfeed), "a V1 record's CRC");
    assert_eq!(
        v1.meta().previous_checksum,
        Some(0xbeef),
        "and the one it chains from"
    );
    let v2 = Entry::new(EntryMeta::new(0, None), chunk(b"x"), 0..1);
    assert_eq!(
        (v2.meta().checksum, v2.meta().previous_checksum),
        (None, None),
        "V2 entries have none"
    );
}

#[test]
fn an_entry_in_a_copy_reads_the_copy() {
    let storage = Storage::Owned(Rc::new(b"joined across blocks".to_vec()));
    let entry = Entry::new(EntryMeta::new(1, None), storage, 0..6);
    assert_eq!(&*entry, b"joined", "a copied record's bytes");
}

#[test]
fn a_clone_shares_the_chunk() {
    let chunk = Rc::new(Chunk::from_vec(ChunkKey::new(0, 0), b"abc".to_vec()));
    let entry = Entry::new(EntryMeta::new(0, None), Storage::Chunk(chunk.clone()), 1..3);
    let clone = entry.clone();
    assert_eq!(
        Rc::strong_count(&chunk),
        3,
        "the entry and its clone each hold the chunk, without a copy"
    );
    assert_eq!(&*clone, b"bc", "the clone reads the same bytes");
    drop((entry, clone));
    assert_eq!(
        Rc::strong_count(&chunk),
        1,
        "dropping them lets the chunk go"
    );
}

#[test]
fn debug_shows_the_offset_and_length_not_the_bytes() {
    let entry = Entry::new(EntryMeta::new(9, None), chunk(b"secret"), 0..6);
    let shown = format!("{entry:?}");
    assert_eq!(shown, "Entry { offset: 9, len: 6 }", "no payload bytes");
}

#[test]
fn an_entry_is_no_larger_than_before_its_meta() {
    // Offset, CRCs, storage and range: what a cursor hands out per entry.
    assert!(
        std::mem::size_of::<Entry>() <= 56,
        "an Entry is {} bytes",
        std::mem::size_of::<Entry>()
    );
}
