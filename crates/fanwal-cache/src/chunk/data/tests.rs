use super::*;

#[test]
fn keys_sort_by_segment_then_index() {
    let mut keys = vec![
        ChunkKey::new(2, 0),
        ChunkKey::new(1, 5),
        ChunkKey::new(1, 0),
        ChunkKey::new(0, u64::MAX),
    ];
    keys.sort();
    assert_eq!(
        keys,
        [
            ChunkKey::new(0, u64::MAX),
            ChunkKey::new(1, 0),
            ChunkKey::new(1, 5),
            ChunkKey::new(2, 0),
        ],
        "offset order: every chunk of a segment before the next segment"
    );
    assert_eq!(ChunkKey::new(3, 4).segment(), 3);
    assert_eq!(ChunkKey::new(3, 4).index(), 4);
}

#[test]
fn chunks_grow_without_moving() {
    let chunk = Chunk::with_capacity(ChunkKey::new(0, 0), 64);
    assert!(chunk.is_empty());
    chunk.append(b"hello");
    let before = chunk.bytes();
    chunk.append(b" world");
    assert_eq!(before, b"hello", "a slice taken earlier is unchanged");
    assert_eq!(chunk.bytes(), b"hello world");
    assert_eq!(chunk.len(), 11);
    assert!(!chunk.is_empty());
    assert_eq!(chunk.capacity(), 64);
}

#[test]
fn a_chunk_from_a_vector_holds_its_bytes() {
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(b"read from disk");
    let chunk = Chunk::from_vec(ChunkKey::new(7, 1), bytes);
    assert_eq!(chunk.key(), ChunkKey::new(7, 1));
    assert_eq!(chunk.bytes(), b"read from disk");
    assert!(chunk.capacity() >= 32, "the vector's capacity is kept");
    chunk.append(b"!");
    assert_eq!(chunk.bytes(), b"read from disk!");
}

#[test]
#[should_panic(expected = "don't fit")]
fn chunks_never_grow_past_their_capacity() {
    let chunk = Chunk::with_capacity(ChunkKey::new(0, 0), 4);
    chunk.append(b"hello");
}

#[test]
fn debug_shows_the_key_and_sizes_not_the_bytes() {
    let chunk = Chunk::with_capacity(ChunkKey::new(1, 2), 8);
    chunk.append(b"secret");
    let shown = format!("{chunk:?}");
    assert!(shown.contains("len: 6"), "{shown}");
    assert!(shown.contains("capacity: 8"), "{shown}");
    assert!(!shown.contains("secret"), "{shown}");
}

#[test]
fn verified_bytes_grow_only_without_a_gap() {
    let chunk = Chunk::with_capacity(ChunkKey::new(0, 0), 64);
    chunk.append(&[1; 40]);
    assert_eq!(chunk.verified(), 0, "nothing is verified at first");
    chunk.mark_verified(10, 20);
    assert_eq!(chunk.verified(), 0, "a gap from the start");
    chunk.mark_verified(0, 10);
    chunk.mark_verified(10, 20);
    assert_eq!(chunk.verified(), 20);
    chunk.mark_verified(5, 15);
    assert_eq!(chunk.verified(), 20, "never moves back");
    chunk.mark_verified(20, 60);
    assert_eq!(chunk.verified(), 40, "never past the filled bytes");
}

#[test]
fn a_chunk_read_from_disk_starts_unverified() {
    let chunk = Chunk::from_vec(ChunkKey::new(7, 1), b"read from disk".to_vec());
    assert_eq!(chunk.verified(), 0);
}
