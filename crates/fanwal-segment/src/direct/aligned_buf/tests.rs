use super::*;

#[test]
fn capacity_rounds_up_to_whole_pages() {
    for (asked, capacity) in [
        (0, PAGE_SIZE),
        (1, PAGE_SIZE),
        (PAGE_SIZE, PAGE_SIZE),
        (PAGE_SIZE + 1, 2 * PAGE_SIZE),
        (5 * PAGE_SIZE - 1, 5 * PAGE_SIZE),
    ] {
        let buf = AlignedBuf::with_capacity(asked);
        assert_eq!(buf.capacity(), capacity, "{asked} bytes asked for");
        assert!(buf.is_empty());
    }
}

#[test]
fn the_memory_is_page_aligned() {
    for capacity in [1, PAGE_SIZE, 3 * PAGE_SIZE] {
        let mut buf = AlignedBuf::with_capacity(capacity);
        buf.resize(1);
        let address = buf.as_slice().as_ptr() as usize;
        assert_eq!(
            address % PAGE_SIZE,
            0,
            "a buffer of {capacity} at {address:#x}"
        );
    }
}

#[test]
fn extend_appends_and_clear_empties() {
    let mut buf = AlignedBuf::with_capacity(PAGE_SIZE);
    buf.extend_from_slice(b"abc");
    buf.extend_from_slice(b"de");
    assert_eq!(buf.as_slice(), b"abcde");
    assert_eq!(buf.len(), 5);
    buf.clear();
    assert!(buf.is_empty());
    assert_eq!(buf.capacity(), PAGE_SIZE, "clearing keeps the memory");
    buf.extend_from_slice(&[9; PAGE_SIZE]);
    assert_eq!(buf.len(), PAGE_SIZE, "a buffer fills to its capacity");
}

#[test]
fn resize_grows_with_zeros_and_shrinks() {
    let mut buf = AlignedBuf::with_capacity(PAGE_SIZE);
    buf.resize(4);
    assert_eq!(buf.as_slice(), [0; 4], "a new buffer grows with zeros");
    buf.clear();
    buf.extend_from_slice(b"abcdef");
    buf.resize(2);
    assert_eq!(buf.as_slice(), b"ab");
    buf.resize(5);
    assert_eq!(
        buf.as_slice(),
        b"ab\0\0\0",
        "bytes dropped by a shrink come back as zeros"
    );
    buf.resize(PAGE_SIZE);
    assert_eq!(buf.len(), PAGE_SIZE);
}

#[test]
#[should_panic(expected = "1 bytes don't fit after 4096 in an aligned buffer of 4096")]
fn extending_past_the_capacity_panics() {
    let mut buf = AlignedBuf::with_capacity(PAGE_SIZE);
    buf.resize(PAGE_SIZE);
    buf.extend_from_slice(b"x");
}

#[test]
#[should_panic(expected = "resize to 4097 in an aligned buffer of 4096")]
fn resizing_past_the_capacity_panics() {
    let mut buf = AlignedBuf::with_capacity(PAGE_SIZE);
    buf.resize(PAGE_SIZE + 1);
}

#[test]
fn io_sees_the_filled_bytes_and_the_whole_capacity() {
    use compio::buf::{IoBuf, IoBufMut};

    let mut buf = AlignedBuf::with_capacity(PAGE_SIZE);
    buf.extend_from_slice(b"filled");
    assert_eq!(buf.as_init(), b"filled", "a write sends the filled bytes");
    assert_eq!(
        buf.as_uninit().len(),
        PAGE_SIZE,
        "a read may fill the whole capacity"
    );
}

#[test]
fn debug_shows_sizes_not_bytes() {
    let mut buf = AlignedBuf::with_capacity(1);
    buf.extend_from_slice(b"hidden");
    let shown = format!("{buf:?}");
    assert_eq!(shown, "AlignedBuf { len: 6, capacity: 4096 }");
}
