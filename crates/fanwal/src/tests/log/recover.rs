use fanwal_segment::resolve_io_mode;

use super::*;
use crate::metrics::Meter;
use crate::testing::{CHUNK, SEGMENT, append_all, builder, io_mode, temp_dir, v1_builder, v1_path};

/// The options of `testing::v1_builder` and `testing::builder`.
fn options(format: Format) -> Options {
    Options {
        chunk_size: CHUNK,
        segment_size: SEGMENT,
        max_entry_size: Some(match format {
            Format::V1 => 40 << 10,
            Format::V2 => 16 << 10,
        }),
        buffer: Some(crate::testing::own_buffer(16 * CHUNK)),
        io_mode: io_mode(),
        format,
        ..Options::default()
    }
}

fn metrics() -> LogMetrics {
    LogMetrics::new(&Meter::default(), 16 * CHUNK)
}

async fn direct(dir: &Path) -> bool {
    resolve_io_mode(dir, io_mode())
        .await
        .expect("the I/O mode resolves")
}

/// The V1 records of a segment file: each one's position and CRC.
fn records(bytes: &[u8]) -> Vec<(usize, u32)> {
    let mut records = Vec::new();
    let mut at = 0;
    while let v1::Step::Record(record) = v1::next_record(&bytes[at..]) {
        records.push((at, record.crc));
        at += record.size;
    }
    records
}

/// Writes a V1 log of `count` entries in `dir` and closes it; returns the
/// segments' bases.
async fn v1_log(dir: &Path, count: u64) -> Vec<u64> {
    let log = v1_builder(dir).open().await.expect("opens");
    append_all(&log, 0..count).await;
    let bases = log
        .shared()
        .state
        .borrow()
        .segments
        .keys()
        .copied()
        .collect();
    log.close().await.expect("closes");
    bases
}

/// Loads sealed segment `base`, which must load.
async fn load(dir: &Path, base: u64) -> SealedV1 {
    let options = options(Format::V1);
    let loaded = load_sealed_v1(dir, base, &options, direct(dir).await, &metrics()).await;
    match loaded {
        Ok(sealed) => sealed,
        Err(SealedError::Empty) => panic!("segment {base} is empty"),
        Err(SealedError::Failed(error)) => panic!("segment {base}: {error}"),
    }
}

#[compio::test]
async fn a_sealed_v1_segment_loads_from_its_index() {
    let dir = temp_dir();
    let bases = v1_log(dir.path(), 600).await;
    let index = std::fs::read(v1_index_path(dir.path(), 0)).expect("an index");
    let sealed = load(dir.path(), 0).await;
    let bytes = std::fs::read(v1_path(dir.path(), 0)).expect("reads");
    let records = records(&bytes);
    assert_eq!(
        records.len() as u64,
        bases[1],
        "the first segment holds the offsets before the second"
    );
    assert_eq!(
        sealed.last_crc,
        records.last().expect("a record").1,
        "the last record's CRC seeds the next segment"
    );
    let info = &sealed.info;
    assert!(
        !info.active && !info.damaged && info.reader.is_some(),
        "sealed, readable, its reader open"
    );
    assert_eq!(info.format, Format::V1, "a V1 segment");
    assert_eq!(
        info.index
            .first()
            .map(|point| (point.first_offset, point.position)),
        Some((0, 0)),
        "indexed from the first record"
    );
    assert!(
        info.index.iter().all(|point| records
            .get(usize::try_from(point.first_offset).expect("small"))
            .is_some_and(|(at, _)| *at as u64 == point.position)),
        "every point is an entry's position"
    );
    assert_eq!(
        std::fs::read(v1_index_path(dir.path(), 0)).expect("an index"),
        index,
        "a good index is left as it is"
    );
}

#[compio::test]
async fn a_missing_or_damaged_v1_index_is_rebuilt() {
    let dir = temp_dir();
    v1_log(dir.path(), 600).await;
    let path = v1_index_path(dir.path(), 0);
    let good = std::fs::read(&path).expect("an index");

    std::fs::remove_file(&path).expect("removes");
    let rebuilt = load(dir.path(), 0).await;
    assert_eq!(
        std::fs::read(&path).expect("written back"),
        good,
        "the rebuilt index is the one the writer wrote"
    );

    let mut damaged = good.clone();
    damaged[6] ^= 1;
    std::fs::write(&path, &damaged).expect("writes");
    let again = load(dir.path(), 0).await;
    assert_eq!(std::fs::read(&path).expect("reads"), good, "written back");
    assert_eq!(
        (rebuilt.last_crc, rebuilt.info.index.len()),
        (again.last_crc, again.info.index.len()),
        "either way the segment loads the same"
    );
}

#[compio::test]
async fn a_v1_segment_with_no_entry_is_empty() {
    let dir = temp_dir();
    std::fs::write(v1_path(dir.path(), 0), vec![0; SEGMENT as usize + 1]).expect("writes");
    let options = options(Format::V1);
    let loaded = load_sealed_v1(
        dir.path(),
        0,
        &options,
        direct(dir.path()).await,
        &metrics(),
    )
    .await;
    assert!(
        matches!(loaded, Err(SealedError::Empty)),
        "a zeroed segment holds nothing"
    );
    assert!(
        !v1_index_path(dir.path(), 0).exists(),
        "no index is written for it"
    );
}

#[compio::test]
async fn a_v1_index_pointing_at_a_damaged_last_record_fails() {
    let dir = temp_dir();
    v1_log(dir.path(), 600).await;
    let path = v1_path(dir.path(), 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    let (last, _) = *records(&bytes).last().expect("a record");
    bytes[last + v1::HEADER_SIZE] ^= 1;
    std::fs::write(&path, &bytes).expect("writes");
    let options = options(Format::V1);
    let loaded = load_sealed_v1(
        dir.path(),
        0,
        &options,
        direct(dir.path()).await,
        &metrics(),
    )
    .await;
    match loaded {
        Err(SealedError::Failed(Error::Corrupt { segment, position })) => assert_eq!(
            (segment, position),
            (0, last as u64),
            "the last record the index names"
        ),
        Err(SealedError::Failed(other)) => panic!("corrupt, not {other}"),
        Err(SealedError::Empty) => panic!("corrupt, not empty"),
        Ok(_) => panic!("a damaged last record fails the load"),
    }
}

#[compio::test]
async fn a_new_v2_segment_starts_empty_at_its_base() {
    let dir = temp_dir();
    let options = options(Format::V2);
    let direct = direct(dir.path()).await;
    let recovered = recover_v2(dir.path(), 77, None, &options, direct, &metrics())
        .await
        .expect("creates the segment");
    assert_eq!(recovered.head(), 77, "the next entry is the base");
    assert_eq!(recovered.last_offset, None, "no entry");
    assert!(recovered.kept.is_empty(), "nothing was read");
    assert!(
        recovered.info.active && recovered.info.written == 0,
        "being written, from its start"
    );
    assert_eq!(recovered.resume.format, Format::V2, "resumes V2");
    assert!(
        Format::V2.segment_path(dir.path(), 77).exists(),
        "its file is made"
    );
}

#[compio::test]
async fn an_existing_v2_segment_is_scanned_to_its_end() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..250).await;
    let written = log.shared().state.borrow().segments[&0].written;
    drop(log);
    let options = Options {
        buffer: Some(crate::testing::own_buffer(2 * CHUNK)),
        ..options(Format::V2)
    };
    let direct = direct(dir.path()).await;
    let recovered = recover_v2(
        dir.path(),
        0,
        Some(Barrier::default()),
        &options,
        direct,
        &metrics(),
    )
    .await
    .expect("recovers");
    assert_eq!(recovered.head(), 250, "every entry");
    assert_eq!(
        recovered.info.written, written,
        "the data ends where it did"
    );
    let kept: Vec<u64> = recovered.kept.iter().map(|(index, _)| *index).collect();
    let last = written / CHUNK as u64;
    assert_eq!(
        kept,
        [last - 1, last],
        "the last chunks read are kept, as many as the memory holds"
    );
}

#[compio::test]
async fn data_after_the_end_of_a_v1_tail_is_zeroed() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..20).await;
    drop(log);
    let path = v1_path(dir.path(), 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    let (at, _) = *records(&bytes).last().expect("a record");
    let v1::Step::Record(last) = v1::next_record(&bytes[at..]) else {
        panic!("the last record is whole");
    };
    let end = at + last.size;
    // A zero size, then stale bytes: the end, but not zeroed.
    bytes[end + 4..end + 12].copy_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
    bytes[end + 100] = 9;
    std::fs::write(&path, &bytes).expect("writes");

    let options = options(Format::V1);
    let direct = direct(dir.path()).await;
    let recovered = recover_v1(
        dir.path(),
        0,
        0,
        Some(Barrier::default()),
        &options,
        direct,
        &metrics(),
    )
    .await
    .expect("recovers");
    assert_eq!(recovered.head(), 20, "every entry");
    assert_eq!(recovered.info.written, end as u64, "the data ends there");
    drop(recovered);
    let bytes = std::fs::read(&path).expect("reads");
    assert!(
        bytes[end..].iter().all(|byte| *byte == 0),
        "everything after the end is zero, so new records can't run into it"
    );
}

#[compio::test]
async fn a_v1_tail_resumes_its_chain_and_index() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..20).await;
    drop(log);
    let bytes = std::fs::read(v1_path(dir.path(), 0)).expect("reads");
    let records = records(&bytes);
    let options = options(Format::V1);
    let direct = direct(dir.path()).await;
    let recovered = recover_v1(
        dir.path(),
        0,
        0,
        Some(Barrier::default()),
        &options,
        direct,
        &metrics(),
    )
    .await
    .expect("recovers");
    assert_eq!(
        recovered.resume.chain,
        records.last().expect("a record").1,
        "the next record chains from the last"
    );
    let positions: Vec<u8> = records
        .iter()
        .flat_map(|(at, _)| u32::try_from(*at).expect("small").to_be_bytes())
        .collect();
    assert_eq!(recovered.resume.positions, positions, "an index entry each");
}

#[compio::test]
async fn a_sealed_v1_segment_that_cant_be_opened_fails() {
    let dir = temp_dir();
    let options = options(Format::V1);
    let loaded = load_sealed_v1(
        dir.path(),
        0,
        &options,
        direct(dir.path()).await,
        &metrics(),
    )
    .await;
    assert!(
        matches!(loaded, Err(SealedError::Failed(Error::Io(_)))),
        "a missing segment file is an I/O error, not an empty segment"
    );
}

#[test]
fn a_v1_position_past_4_gib_is_corrupt() {
    assert_eq!(
        position_bytes(3, 0x0102_0304).ok(),
        Some([1, 2, 3, 4]),
        "big-endian, as the index stores it"
    );
    let position = u64::from(u32::MAX) + 1;
    assert!(
        matches!(
            position_bytes(3, position),
            Err(Error::Corrupt { segment: 3, position: at }) if at == position
        ),
        "an index position is 32 bits"
    );
}

/// Writes segment `base` in `dir` as V2 records holding `batches`, each a
/// first offset and a count of one-byte entries, then zeros.
fn write_v2_segment(dir: &Path, base: u64, batches: &[(u64, usize)]) {
    let mut writer = RecordWriter::new(log_number(base));
    let mut bytes = Vec::new();
    for (first, count) in batches {
        let mut batch = fanwal_codec::BatchBuilder::new(*first);
        for _ in 0..*count {
            batch.push(b"x");
        }
        writer.write(batch.finish(), &mut bytes);
    }
    bytes.resize(usize::try_from(SEGMENT).expect("small"), 0);
    std::fs::write(Format::V2.segment_path(dir, base), bytes).expect("writes");
}

#[compio::test]
async fn a_v2_batch_out_of_place_or_empty_is_corrupt() {
    for (case, batches) in [
        ("a gap before the second batch", [(10, 2), (13, 1)]),
        ("an offset repeated", [(10, 2), (11, 1)]),
        ("an empty batch", [(10, 2), (12, 0)]),
    ] {
        let dir = temp_dir();
        write_v2_segment(dir.path(), 10, &batches);
        let direct = direct(dir.path()).await;
        let options = options(Format::V2);
        let result = recover_v2(
            dir.path(),
            10,
            Some(Barrier::default()),
            &options,
            direct,
            &metrics(),
        )
        .await;
        assert!(
            matches!(result, Err(Error::Corrupt { segment: 10, position }) if position > 0),
            "{case}: the second record is corrupt"
        );
    }
    let dir = temp_dir();
    write_v2_segment(dir.path(), 10, &[(11, 1)]);
    let direct = direct(dir.path()).await;
    let result = recover_v2(
        dir.path(),
        10,
        Some(Barrier::default()),
        &options(Format::V2),
        direct,
        &metrics(),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(Error::Corrupt {
                segment: 10,
                position: 0
            })
        ),
        "the first batch starts at the base"
    );
}

#[test]
fn a_barrier_lets_go_only_of_what_is_past_the_quorum() {
    let none = Barrier::default();
    assert!(!none.may_discard(0), "without a quorum watch, nothing");
    assert!(!none.may_discard(u64::MAX), "at all");
    let empty = Barrier::at(None);
    assert!(empty.may_discard(0), "nothing committed: anything");
    let at = Barrier::at(Some(10));
    assert!(!at.may_discard(9), "below the quorum offset");
    assert!(!at.may_discard(10), "at it");
    assert!(at.may_discard(11), "past it");
}

/// Writes `[0, 20)` to a new log in `format` in `dir`, one record each,
/// drops it, and damages the record of 19, the last. Returns where the
/// record of 18 ends.
async fn damaged_tail(dir: &Path, format: Format) -> u64 {
    let log = match format {
        Format::V1 => v1_builder(dir),
        Format::V2 => builder(dir),
    }
    .open()
    .await
    .expect("opens");
    append_all(&log, 0..19).await;
    let end = log.shared().state.borrow().segments[&0].written;
    append_all(&log, 19..20).await;
    let written = log.shared().state.borrow().segments[&0].written;
    drop(log);
    let path = format.segment_path(dir, 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    // A byte of the last record's entry, past its header.
    let at = usize::try_from(written - 3).expect("small");
    bytes[at] ^= 0xff;
    std::fs::write(&path, &bytes).expect("writes");
    end
}

async fn recover(dir: &Path, format: Format, barrier: Barrier) -> Result<Recovered, Error> {
    let options = options(format);
    let direct = direct(dir).await;
    match format {
        Format::V1 => recover_v1(dir, 0, 0, Some(barrier), &options, direct, &metrics()).await,
        Format::V2 => recover_v2(dir, 0, Some(barrier), &options, direct, &metrics()).await,
    }
}

#[compio::test]
async fn a_damaged_tail_past_the_quorum_goes_and_one_at_or_below_it_is_corrupt() {
    for format in [Format::V1, Format::V2] {
        let dir = temp_dir();
        let end = damaged_tail(dir.path(), format).await;
        for (barrier, case) in [
            (Barrier::default(), "without a quorum watch"),
            (Barrier::at(Some(19)), "at the quorum offset"),
            (Barrier::at(Some(30)), "below it"),
        ] {
            let result = recover(dir.path(), format, barrier).await;
            assert!(
                matches!(result, Err(Error::Corrupt { segment: 0, .. })),
                "{format:?}, damage {case}: {:?}",
                result.map(|recovered| recovered.head())
            );
        }
        for barrier in [Barrier::at(Some(18)), Barrier::at(None)] {
            let dir = temp_dir();
            let end = damaged_tail(dir.path(), format).await;
            let recovered = recover(dir.path(), format, barrier)
                .await
                .unwrap_or_else(|error| panic!("{format:?}, {barrier:?}: {error:?}"));
            assert_eq!(recovered.head(), 19, "{format:?}: up to the damage");
            assert_eq!(recovered.info.written, end, "{format:?}: the data ends");
            drop(recovered);
            let bytes = std::fs::read(format.segment_path(dir.path(), 0)).expect("reads");
            let end = usize::try_from(end).expect("small");
            assert!(
                bytes[end..].iter().all(|byte| *byte == 0),
                "{format:?}: the damaged write is zeroed"
            );
        }
        let recovered = recover(dir.path(), format, Barrier::at(Some(18)))
            .await
            .expect("recovers");
        assert_eq!(
            recovered.dropped,
            SEGMENT - end,
            "{format:?}: what was zeroed is counted"
        );
    }
}

#[compio::test]
async fn a_v2_record_cut_short_is_damage() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..5).await;
    let end = log.shared().state.borrow().segments[&0].written;
    // Records across blocks, of which only the first block reaches the
    // disk.
    let big = vec![7; 15 << 10];
    for _ in 0..3 {
        log.append(log.next_offset(), &big).await.expect("appends");
    }
    drop(log);
    let path = Format::V2.segment_path(dir.path(), 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    let block = fanwal_codec::BLOCK_SIZE;
    let cut = (usize::try_from(end).expect("small") / block + 1) * block;
    bytes[cut..].fill(0);
    std::fs::write(&path, &bytes).expect("writes");
    let result = recover(dir.path(), Format::V2, Barrier::default()).await;
    assert!(
        matches!(result, Err(Error::Corrupt { segment: 0, .. })),
        "a record whose last fragments are missing is damage"
    );
    let recovered = recover(dir.path(), Format::V2, Barrier::at(Some(4)))
        .await
        .expect("past the quorum: it goes");
    assert!(recovered.head() >= 5, "what was whole stays");
}
