use super::*;

fn encoded(value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    encode_varint(value, &mut out);
    out
}

#[test]
fn values_take_one_more_byte_at_each_seven_bit_boundary() {
    let cases: [(u64, usize); 12] = [
        (0, 1),
        (1, 1),
        (0x7f, 1),
        (0x80, 2),
        (0x3fff, 2),
        (0x4000, 3),
        (0x1f_ffff, 3),
        (0x20_0000, 4),
        (u64::from(u32::MAX), 5),
        ((1 << 63) - 1, 9),
        (1 << 63, 10),
        (u64::MAX, 10),
    ];
    for (value, len) in cases {
        let bytes = encoded(value);
        assert_eq!(bytes.len(), len, "{value:#x} takes {len} bytes");
        assert_eq!(
            decode_varint(&bytes),
            Some((value, len)),
            "{value:#x} round trips"
        );
    }
}

#[test]
fn the_low_bits_come_first() {
    assert_eq!(encoded(300), [0xac, 0x02]);
    assert_eq!(encoded(0x80), [0x80, 0x01]);
}

#[test]
fn decoding_stops_at_the_last_byte() {
    let mut bytes = encoded(300);
    bytes.extend_from_slice(&[0xff, 0xff]);
    assert_eq!(
        decode_varint(&bytes),
        Some((300, 2)),
        "bytes after the varint are not read"
    );
}

#[test]
fn a_varint_cut_short_is_rejected() {
    assert_eq!(decode_varint(&[]), None);
    assert_eq!(decode_varint(&[0x80]), None);
    let bytes = encoded(u64::MAX);
    for cut in 0..bytes.len() {
        assert_eq!(decode_varint(&bytes[..cut]), None, "{cut} of 10 bytes");
    }
}

#[test]
fn a_varint_past_64_bits_is_rejected() {
    // The tenth byte holds bit 63 only.
    let mut over = vec![0xff; 9];
    over.push(0x02);
    assert_eq!(decode_varint(&over), None, "bit 64 set");
    let mut eleven = vec![0x80; 9];
    eleven.extend_from_slice(&[0x81, 0x01]);
    assert_eq!(decode_varint(&eleven), None, "an eleventh byte");
    assert_eq!(decode_varint(&[0x80; 11]), None, "ten continuation bytes");
}
