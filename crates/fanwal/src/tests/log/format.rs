use super::*;

#[test]
fn each_format_names_its_segments() {
    let dir = Path::new("/wal");
    assert_eq!(
        Format::V1.segment_path(dir, 42),
        Path::new("/wal/42.txnx"),
        "V1 names a segment by its first offset"
    );
    assert_eq!(
        Format::V2.segment_path(dir, 42),
        Path::new("/wal/00000000000000000042.seg"),
        "V2 pads the first offset to 20 digits"
    );
}

#[test]
fn a_v1_file_is_one_byte_past_its_segment() {
    assert_eq!(Format::V1.file_len(4096), 4097, "as V1 files always are");
    assert_eq!(Format::V2.file_len(4096), 4096, "exactly the segment");
}

#[test]
fn v2_is_the_default() {
    assert_eq!(Format::default(), Format::V2, "new logs write V2");
}
