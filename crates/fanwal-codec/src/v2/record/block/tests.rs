use super::*;

#[test]
fn mask_round_trips_and_changes_the_value() {
    for crc in [0, 1, 0x8000, 0xdead_beef, u32::MAX] {
        assert_eq!(unmask(mask(crc)), crc, "unmask undoes mask for {crc:#x}");
        assert_ne!(mask(crc), crc, "a stored CRC differs from the CRC {crc:#x}");
    }
}

#[test]
fn fragment_kinds_round_trip_through_their_byte() {
    for kind in [
        FragmentKind::Full,
        FragmentKind::First,
        FragmentKind::Middle,
        FragmentKind::Last,
    ] {
        assert_ne!(
            kind.as_byte(),
            0,
            "zero is the end of the data, never a kind"
        );
        assert_eq!(FragmentKind::from_byte(kind.as_byte()), Some(kind));
    }
    for byte in [0, 5, 0x80, u8::MAX] {
        assert_eq!(
            FragmentKind::from_byte(byte),
            None,
            "byte {byte} is no kind"
        );
    }
}

#[test]
fn the_log_number_is_the_low_32_bits_of_the_base_offset() {
    assert_eq!(log_number(0), 0);
    assert_eq!(log_number(7), 7);
    assert_eq!(log_number(u64::from(u32::MAX)), u32::MAX);
    assert_eq!(log_number(1 << 32), 0, "the high bits are dropped");
    assert_eq!(log_number((5 << 32) | 9), 9);
}

#[test]
fn each_log_number_seeds_its_own_chain() {
    assert_ne!(chain_seed(1), chain_seed(2));
    assert_eq!(chain_seed(3), chain_seed(3), "the seed is a pure function");
}

#[test]
fn a_fragment_crc_covers_the_previous_crc_kind_log_and_payload() {
    let base = fragment_crc(1, FragmentKind::Full, 9, b"payload");
    assert_ne!(base, fragment_crc(2, FragmentKind::Full, 9, b"payload"));
    assert_ne!(base, fragment_crc(1, FragmentKind::First, 9, b"payload"));
    assert_ne!(base, fragment_crc(1, FragmentKind::Full, 10, b"payload"));
    assert_ne!(base, fragment_crc(1, FragmentKind::Full, 9, b"payloae"));
    assert_eq!(base, fragment_crc(1, FragmentKind::Full, 9, b"payload"));
}

#[test]
fn block_remaining_counts_to_the_next_boundary() {
    let block = BLOCK_SIZE as u64;
    assert_eq!(block_remaining(0), BLOCK_SIZE);
    assert_eq!(block_remaining(1), BLOCK_SIZE - 1);
    assert_eq!(block_remaining(block - 1), 1);
    assert_eq!(
        block_remaining(block),
        BLOCK_SIZE,
        "a boundary starts a whole block"
    );
    assert_eq!(block_remaining(3 * block + 100), BLOCK_SIZE - 100);
}
