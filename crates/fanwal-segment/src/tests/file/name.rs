use super::*;

#[test]
fn v2_names_are_zero_padded_to_sort_by_offset() {
    let dir = Path::new("/log");
    assert_eq!(
        segment_path(dir, 1024),
        Path::new("/log/00000000000000001024.seg")
    );
    assert_eq!(
        spare_path(dir, 7),
        Path::new("/log/free-00000000000000000007.seg")
    );
    let mut names: Vec<String> = [100, 9, 1 << 40, 0]
        .into_iter()
        .map(|base| segment_path(dir, base).display().to_string())
        .collect();
    names.sort();
    assert_eq!(
        names,
        [0, 9, 100, 1 << 40].map(|base| segment_path(dir, base).display().to_string()),
        "names sort as their offsets do"
    );
}

#[test]
fn v2_names_parse_back() {
    for base in [0, 1, 1024, u64::from(u32::MAX) + 1, u64::MAX] {
        let segment = segment_path(Path::new("/log"), base);
        let segment = segment.file_name().unwrap().to_str().unwrap();
        assert_eq!(parse_file_name(segment), Some(FileName::Segment(base)));
        let spare = spare_path(Path::new("/log"), base);
        let spare = spare.file_name().unwrap().to_str().unwrap();
        assert_eq!(parse_file_name(spare), Some(FileName::Spare(base)));
    }
}

#[test]
fn malformed_v2_names_are_not_a_logs() {
    for name in [
        "1024.seg",
        "0000000000000001024.seg",
        "000000000000000001024.seg",
        "0000000000000000102x.seg",
        "+0000000000000001024.seg",
        "99999999999999999999.seg",
        "free-1024.seg",
        "free-.seg",
        "free00000000000000001024.seg",
        ".seg",
        "00000000000000001024.seg.tmp",
        "00000000000000001024",
    ] {
        assert_eq!(parse_file_name(name), None, "{name}");
    }
}

#[test]
fn v1_names_parse() {
    let dir = Path::new("/log");
    assert_eq!(v1_segment_path(dir, 1024), Path::new("/log/1024.txnx"));
    assert_eq!(v1_index_path(dir, 0), Path::new("/log/0.idxx"));
    assert_eq!(
        parse_file_name("1024.txnx"),
        Some(FileName::V1Segment(1024))
    );
    assert_eq!(parse_file_name("7.idxx"), Some(FileName::V1Index(7)));
    assert_eq!(
        parse_file_name("0007.txnx"),
        Some(FileName::V1Segment(7)),
        "leading zeros are still the number"
    );
    assert_eq!(
        parse_file_name(&format!("{}.txnx", u64::MAX)),
        Some(FileName::V1Segment(u64::MAX))
    );
}

#[test]
fn names_before_v1_are_recognised() {
    assert_eq!(parse_file_name("7.txn"), Some(FileName::V0Segment(7)));
    assert_eq!(parse_file_name("7.idx"), Some(FileName::V0Index(7)));
    let dir = Path::new("/wal");
    assert_eq!(v0_segment_path(dir, 7), Path::new("/wal/7.txn"));
    assert_eq!(v0_index_path(dir, 7), Path::new("/wal/7.idx"));
    assert_eq!(parse_file_name("x.txn"), None);
}

#[test]
fn malformed_v1_names_are_not_a_logs() {
    for name in [
        "x.txnx",
        ".txnx",
        "-1.txnx",
        "+1.txnx",
        "1.2.txnx",
        " 1.txnx",
        "18446744073709551616.txnx",
        "1.TXNX",
        "1.log",
        "1.",
        "1",
        "notes.txt",
        "",
    ] {
        assert_eq!(parse_file_name(name), None, "{name:?}");
    }
}

#[test]
fn the_next_file_is_no_segment_of_either_format() {
    let next = next_path(Path::new("/log"));
    assert_eq!(next, Path::new("/log/next.seg"));
    assert_eq!(parse_file_name("next.seg"), None, "fanwal lists no segment");
    assert!(
        !"next.seg".ends_with(".txnx"),
        "the Go WAL lists only `*.txnx` files"
    );
}

#[test]
fn reset_names_parse_back() {
    let dir = Path::new("/log");
    for base in [0, 50, u64::MAX] {
        let v2 = reset_path(dir, base);
        let v2 = v2.file_name().unwrap().to_str().unwrap();
        assert_eq!(parse_file_name(v2), Some(FileName::Reset(base)), "{v2}");
        let v1 = v1_reset_path(dir, base);
        let v1 = v1.file_name().unwrap().to_str().unwrap();
        assert_eq!(parse_file_name(v1), Some(FileName::V1Reset(base)), "{v1}");
    }
    assert_eq!(
        reset_path(dir, 7),
        Path::new("/log/reset-00000000000000000007.seg")
    );
    assert_eq!(v1_reset_path(dir, 7), Path::new("/log/reset-7.pending"));
    assert_eq!(old_v1_reset_path(dir, 7), Path::new("/log/reset-7.txnx"));
    assert_eq!(
        parse_file_name("reset-7.txnx"),
        Some(FileName::OldV1Reset(7)),
        "the name 0.6 and 0.7 gave it"
    );
    for name in [
        "reset-7.seg",
        "reset-.txnx",
        "reset-x.txnx",
        "reset-7.idxx",
        "reset-.pending",
        "reset-7.other",
    ] {
        assert_eq!(parse_file_name(name), None, "{name}");
    }
}

#[test]
fn the_cut_file_is_not_a_segment() {
    let cut = cut_path(Path::new("/log"));
    assert_eq!(cut, Path::new("/log/cut.seg"));
    assert_eq!(parse_file_name("cut.seg"), None, "cut.seg is no segment");
}

/// Whether the Go WAL takes a file `name` for a segment: it lists `*.txn`
/// and `*.txnx`.
fn go_wal_lists(name: &str) -> bool {
    name.ends_with(".txn") || name.ends_with(".txnx")
}

#[test]
fn the_go_wal_lists_no_file_fanwal_names_but_v1_segments() {
    let dir = Path::new("/log");
    for base in [0, 7, u64::MAX] {
        let made = [
            segment_path(dir, base),
            spare_path(dir, base),
            next_path(dir),
            reset_path(dir, base),
            v1_reset_path(dir, base),
            cut_path(dir),
            v1_index_path(dir, base),
        ];
        for path in made {
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(!go_wal_lists(name), "{name}");
        }
    }
    assert!(
        go_wal_lists("reset-7.txnx"),
        "what 0.6 and 0.7 named a V1 reset"
    );
}
