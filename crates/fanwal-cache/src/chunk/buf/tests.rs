use super::*;

#[test]
fn a_new_buffer_is_empty_with_its_capacity() {
    let buf = ChunkBuf::with_capacity(16);
    assert!(buf.bytes().is_empty());
    assert_eq!(buf.capacity(), 16);
}

#[test]
fn appends_fill_up_to_the_capacity() {
    let buf = ChunkBuf::with_capacity(8);
    buf.append(b"abc");
    buf.append(b"");
    buf.append(b"defgh");
    assert_eq!(buf.bytes(), b"abcdefgh", "exactly full");
}

#[test]
fn slices_stay_valid_while_the_buffer_grows() {
    let buf = ChunkBuf::with_capacity(1024);
    buf.append(&[1; 100]);
    let early = buf.bytes();
    for round in 0..9u8 {
        buf.append(&[round; 100]);
    }
    assert_eq!(early, &[1; 100][..], "the first slice still reads the same");
    assert_eq!(buf.bytes().len(), 1000);
}

#[test]
fn a_buffer_from_a_vector_keeps_its_bytes_and_capacity() {
    let mut bytes = Vec::with_capacity(10);
    bytes.extend_from_slice(b"four");
    let capacity = bytes.capacity();
    let buf = ChunkBuf::from_vec(bytes);
    assert_eq!(buf.bytes(), b"four");
    assert_eq!(buf.capacity(), capacity);
    buf.append(b"more");
    assert_eq!(buf.bytes(), b"fourmore");
}

#[test]
fn a_zero_capacity_buffer_takes_empty_appends() {
    let buf = ChunkBuf::with_capacity(0);
    buf.append(b"");
    assert!(buf.bytes().is_empty());
    let empty = ChunkBuf::from_vec(Vec::new());
    assert!(empty.bytes().is_empty());
}

#[test]
#[should_panic(expected = "2 bytes don't fit after 3 in a chunk of 4")]
fn appending_past_the_capacity_panics() {
    let buf = ChunkBuf::with_capacity(4);
    buf.append(b"abc");
    buf.append(b"de");
}
