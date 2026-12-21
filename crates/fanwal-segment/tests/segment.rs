//! Segment files, with direct I/O where the file system supports it and with
//! the buffered fallback.

#![allow(
    clippy::unwrap_used,
    reason = "a failed unwrap fails the test, in helpers too"
)]

use std::path::Path;

use fanwal_codec::{RecordAssembler, RecordWriter, Step, chain_seed, log_number, next_fragment};
use fanwal_segment::{
    AnySegment, FileName, IoMode, Segment, SegmentKind, parse_file_name, read_index_file,
    remove_file_if_exists, resolve_io_mode, segment_path, spare_path, v1_index_path,
    v1_segment_path, write_index_file,
};

const SIZE: u64 = 1 << 20;

fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory")
}

/// The modes to test in `dir`: buffered always, direct where it works.
async fn modes(dir: &Path) -> Vec<bool> {
    let mut modes = vec![false];
    if resolve_io_mode(dir, IoMode::Auto).await.unwrap() {
        modes.push(true);
    }
    modes
}

/// Frames `records` as the segment with `base` would hold them.
fn frame(base: u64, records: &[&[u8]]) -> Vec<u8> {
    let mut writer = RecordWriter::new(log_number(base));
    let mut out = Vec::new();
    for record in records {
        writer.write(record, &mut out);
    }
    out
}

/// Reads the records from the start of `bytes`.
fn records(base: u64, bytes: &[u8]) -> Vec<Vec<u8>> {
    let log = log_number(base);
    let mut crc = chain_seed(log);
    let mut position = 0usize;
    let mut out = Vec::new();
    let mut assembler = RecordAssembler::new();
    loop {
        match next_fragment(&bytes[position..], position as u64, crc, log) {
            Step::Padding(skip) => position += skip,
            Step::Fragment(fragment) => {
                if assembler.push(fragment.kind, fragment.payload).unwrap() {
                    out.push(assembler.take());
                }
                position += fragment.size;
                crc = fragment.crc;
            }
            Step::End(_) => return out,
        }
    }
}

#[test]
fn file_names_sort_and_parse() {
    let dir = Path::new("/log");
    let name = segment_path(dir, 1024);
    assert_eq!(name.file_name().unwrap(), "00000000000000001024.seg");
    assert_eq!(
        parse_file_name("00000000000000001024.seg"),
        Some(FileName::Segment(1024))
    );
    let spare = spare_path(dir, 7);
    let spare = spare.file_name().unwrap().to_str().unwrap();
    assert_eq!(parse_file_name(spare), Some(FileName::Spare(7)));
    assert_eq!(parse_file_name("1024.seg"), None);
    assert_eq!(parse_file_name("notes.txt"), None);
}

#[compio::test]
async fn appends_are_read_back_and_survive_reopening() {
    let dir = temp_dir();
    for direct in modes(dir.path()).await {
        let base = if direct { 100 } else { 200 };
        let records_in: Vec<Vec<u8>> = (0..50u8)
            .map(|i| vec![i; 100 + usize::from(i) * 37])
            .collect();
        let mut segment = AnySegment::create(
            dir.path(),
            &segment_path(dir.path(), base),
            base,
            SIZE,
            direct,
            true,
            None,
        )
        .await
        .unwrap();
        let mut writer = RecordWriter::new(log_number(base));
        for (index, record) in records_in.iter().enumerate() {
            let mut framed = Vec::new();
            writer.write(record, &mut framed);
            segment.append(&framed, base + index as u64).await.unwrap();
        }
        assert_eq!(segment.written(), writer.position());
        assert_eq!(segment.last_offset(), Some(base + 49));
        let bytes = segment.reader().read(0, 64 * 1024).await.unwrap();
        assert!(records(base, &bytes) == records_in, "direct: {direct}");
        let written = segment.written();
        segment.close().await.unwrap();

        // Reopen, restore and keep appending after the partial page.
        let mut segment =
            AnySegment::open(&segment_path(dir.path(), base), base, SIZE, direct, true)
                .await
                .unwrap();
        segment.restore(written, Some(base + 49)).await.unwrap();
        let mut framed = Vec::new();
        let mut resumed = RecordWriter::resume(log_number(base), written, writer.crc());
        resumed.write(b"after reopening", &mut framed);
        segment.append(&framed, base + 50).await.unwrap();
        let bytes = segment.reader().read(0, 64 * 1024).await.unwrap();
        let read = records(base, &bytes);
        assert_eq!(read.len(), 51);
        assert_eq!(read[50], b"after reopening");
        segment.close().await.unwrap();
    }
}

#[compio::test]
async fn truncate_ends_the_data() {
    let dir = temp_dir();
    for direct in modes(dir.path()).await {
        let base = if direct { 1 } else { 2 };
        let mut segment = AnySegment::create(
            dir.path(),
            &segment_path(dir.path(), base),
            base,
            SIZE,
            direct,
            true,
            None,
        )
        .await
        .unwrap();
        let mut writer = RecordWriter::new(log_number(base));
        let mut cut = 0;
        for index in 0..10u64 {
            if index == 6 {
                cut = writer.position();
            }
            let mut framed = Vec::new();
            writer.write(&[1; 300], &mut framed);
            segment.append(&framed, base + index).await.unwrap();
        }
        segment
            .truncate(cut, fanwal_segment::end_marker_len(cut), Some(base + 5))
            .await
            .unwrap();
        let bytes = segment.reader().read(0, 64 * 1024).await.unwrap();
        assert_eq!(records(base, &bytes).len(), 6, "direct: {direct}");
        segment.seal();
        assert_eq!(segment.kind(), SegmentKind::ReadOnly);
        assert!(segment.append(b"x", base + 6).await.is_err());
        segment.close().await.unwrap();
    }
}

#[compio::test]
async fn a_spare_is_renamed_and_its_old_data_is_stale() {
    let dir = temp_dir();
    let mut old = AnySegment::create(
        dir.path(),
        &segment_path(dir.path(), 5),
        5,
        SIZE,
        false,
        true,
        None,
    )
    .await
    .unwrap();
    old.append(&frame(5, &[b"old one", b"old two"]), 6)
        .await
        .unwrap();
    old.close().await.unwrap();
    compio::fs::rename(segment_path(dir.path(), 5), spare_path(dir.path(), 5))
        .await
        .unwrap();

    let segment = AnySegment::create(
        dir.path(),
        &segment_path(dir.path(), 900),
        900,
        SIZE,
        false,
        true,
        Some(&spare_path(dir.path(), 5)),
    )
    .await
    .unwrap();
    assert!(segment_path(dir.path(), 900).exists());
    assert!(!spare_path(dir.path(), 5).exists());
    let bytes = segment.reader().read(0, 4096).await.unwrap();
    assert!(
        records(900, &bytes).is_empty(),
        "old records must not read as new ones"
    );
    segment.close().await.unwrap();
}

#[compio::test]
async fn direct_mode_fails_where_unsupported_or_works() {
    let dir = temp_dir();
    let auto = resolve_io_mode(dir.path(), IoMode::Auto).await.unwrap();
    let direct = resolve_io_mode(dir.path(), IoMode::Direct).await;
    assert_eq!(direct.is_ok(), auto);
    assert!(!resolve_io_mode(dir.path(), IoMode::Buffered).await.unwrap());
    assert!(!dir.path().join(".fanwal-probe").exists());
}

#[test]
fn v1_file_names_parse() {
    let dir = Path::new("/log");
    assert_eq!(v1_segment_path(dir, 1024), Path::new("/log/1024.txnx"));
    assert_eq!(v1_index_path(dir, 0), Path::new("/log/0.idxx"));
    assert_eq!(
        parse_file_name("1024.txnx"),
        Some(FileName::V1Segment(1024))
    );
    assert_eq!(parse_file_name("7.idxx"), Some(FileName::V1Index(7)));
    assert_eq!(parse_file_name("7.txn"), Some(FileName::BeforeV1(7)));
    assert_eq!(parse_file_name("7.idx"), Some(FileName::BeforeV1(7)));
    assert_eq!(parse_file_name("x.txnx"), None);
    assert_eq!(parse_file_name(".txnx"), None);
    assert_eq!(parse_file_name("-1.txnx"), None);
}

#[compio::test]
async fn index_files_are_written_read_and_removed() {
    let dir = temp_dir();
    let path = v1_index_path(dir.path(), 3);
    assert_eq!(read_index_file(&path).await.unwrap(), None);
    write_index_file(&path, vec![1, 2, 3]).await.unwrap();
    write_index_file(&path, vec![4, 5]).await.unwrap();
    assert_eq!(read_index_file(&path).await.unwrap(), Some(vec![4, 5]));
    remove_file_if_exists(&path).await.unwrap();
    remove_file_if_exists(&path).await.unwrap();
    assert!(!path.exists());
}

#[compio::test]
async fn reads_stop_where_the_file_ends() {
    let dir = temp_dir();
    for direct in modes(dir.path()).await {
        let path = v1_segment_path(dir.path(), u64::from(direct));
        let segment = AnySegment::create(dir.path(), &path, 0, 8193, direct, true, None)
            .await
            .unwrap();
        let reader = segment.reader();
        assert_eq!(reader.file_len().await.unwrap(), 8193);
        assert_eq!(reader.read_available(0, 4096).await.unwrap().len(), 4096);
        assert_eq!(reader.read_available(8192, 4096).await.unwrap(), vec![0]);
        assert!(reader.read_available(12288, 4096).await.unwrap().is_empty());
        drop(reader);
        segment.close().await.unwrap();
    }
}
