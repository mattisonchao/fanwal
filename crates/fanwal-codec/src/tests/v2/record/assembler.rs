use super::*;

#[test]
fn a_full_fragment_is_a_record() {
    let mut assembler = RecordAssembler::new();
    assert!(assembler.push(FragmentKind::Full, b"whole").unwrap());
    assert!(!assembler.is_partial());
    assert_eq!(assembler.take(), b"whole");
    assert!(
        assembler.take().is_empty(),
        "take leaves the assembler empty"
    );
}

#[test]
fn first_middles_and_last_join_into_one_record() {
    let mut assembler = RecordAssembler::new();
    assert!(!assembler.push(FragmentKind::First, b"ab").unwrap());
    assert!(assembler.is_partial());
    assert!(!assembler.push(FragmentKind::Middle, b"cd").unwrap());
    assert!(!assembler.push(FragmentKind::Middle, b"").unwrap());
    assert!(assembler.push(FragmentKind::Last, b"ef").unwrap());
    assert!(!assembler.is_partial());
    assert_eq!(assembler.take(), b"abcdef");

    // The next record starts afresh.
    assert!(assembler.push(FragmentKind::Full, b"next").unwrap());
    assert_eq!(assembler.take(), b"next");
}

#[test]
fn only_first_or_full_can_start_a_record() {
    for kind in [FragmentKind::Middle, FragmentKind::Last] {
        let mut assembler = RecordAssembler::new();
        let error = assembler.push(kind, b"x").unwrap_err();
        assert!(
            matches!(error, CodecError::OutOfOrder { kind: found, partial: false } if found == kind),
            "{kind:?} can't start a record: {error}"
        );
    }
}

#[test]
fn only_middle_or_last_can_follow_a_first() {
    for kind in [FragmentKind::Full, FragmentKind::First] {
        let mut assembler = RecordAssembler::new();
        assert!(!assembler.push(FragmentKind::First, b"x").unwrap());
        let error = assembler.push(kind, b"y").unwrap_err();
        assert!(
            matches!(error, CodecError::OutOfOrder { partial: true, .. }),
            "{kind:?} can't follow a first fragment: {error}"
        );
        assert!(
            !assembler.is_partial(),
            "an out-of-order fragment drops the partial record"
        );
    }
}

#[test]
fn after_an_error_a_record_starts_cleanly() {
    let mut assembler = RecordAssembler::new();
    assert!(!assembler.push(FragmentKind::First, b"lost").unwrap());
    assert!(assembler.push(FragmentKind::Full, b"bad").is_err());
    assert!(assembler.push(FragmentKind::Full, b"good").unwrap());
    assert_eq!(
        assembler.take(),
        b"good",
        "nothing of the lost record is left"
    );
}

#[test]
fn clear_drops_a_partial_record() {
    let mut assembler = RecordAssembler::new();
    assert!(!assembler.push(FragmentKind::First, b"partial").unwrap());
    assembler.clear();
    assert!(!assembler.is_partial());
    assert!(assembler.push(FragmentKind::Full, b"z").unwrap());
    assert_eq!(assembler.take(), b"z");
}
