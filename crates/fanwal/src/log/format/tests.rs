use std::cell::Cell;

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

#[test]
fn the_commit_offset_is_asked_each_time() {
    let asked = Rc::new(Cell::new(0));
    let commit = {
        let asked = asked.clone();
        CommitOffset(Rc::new(move || {
            asked.set(asked.get() + 1);
            (asked.get() > 1).then_some(asked.get())
        }))
    };
    assert_eq!(commit.get(), None, "nothing committed yet");
    assert_eq!(commit.get(), Some(2), "the caller's current answer");
    assert_eq!(asked.get(), 2, "one call per get");
    assert_eq!(format!("{commit:?}"), "CommitOffset", "no closure to show");
}
