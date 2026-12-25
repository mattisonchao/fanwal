use std::cell::Cell;
use std::path::Path;

use fanwal_codec::v1::Step as V1Step;

use super::*;
use crate::Log;
use crate::testing::{
    CHUNK, SEGMENT, append_all, builder, entry, file_names, read_all, shared, temp_dir, v1_builder,
    v1_path, v2_path, yield_now,
};

/// The batches in the V2 segment with `base`: each one's start and its
/// entries.
async fn v2_batches(log: &Log, base: u64) -> Vec<(IndexPoint, u64, Vec<Vec<u8>>)> {
    let shared = shared(log);
    let reader = SegmentReader::open(&v2_path(&shared.dir, base), shared.direct)
        .await
        .expect("the segment opens");
    let mut scanner = Scanner::new(reader, base, CHUNK, SEGMENT, IndexPoint::start(base), 0);
    let mut batches = Vec::new();
    while let Some(record) = scanner.next_record().await.expect("reading succeeds") {
        let batch = decode_batch(&record.payload).expect("a record holds a batch");
        let entries = batch
            .entries
            .iter()
            .map(|range| record.payload[range.clone()].to_vec())
            .collect();
        batches.push((record.start, batch.first_offset, entries));
    }
    batches
}

/// The V1 records in `bytes`: each one's position, previous CRC, CRC and
/// payload.
fn v1_records(bytes: &[u8]) -> Vec<(usize, u32, u32, Vec<u8>)> {
    let mut records = Vec::new();
    let mut at = 0;
    while let V1Step::Record(record) = v1::next_record(&bytes[at..]) {
        records.push((at, record.previous, record.crc, record.payload.to_vec()));
        at += record.size;
    }
    records
}

/// The bases of the log's segments.
fn bases(log: &Log) -> Vec<u64> {
    shared(log)
        .state
        .borrow()
        .segments
        .keys()
        .copied()
        .collect()
}

#[compio::test]
async fn each_batch_is_one_record_with_its_entries() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    for start in (0..60).step_by(12) {
        append_all(&log, start..start + 12).await;
    }
    let batches = v2_batches(&log, 0).await;
    assert_eq!(batches.len(), 5, "five batches of twelve, a record each");
    for (number, (_, first, entries)) in (0_u64..).zip(&batches) {
        assert_eq!(*first, number * 12, "each record starts its batch");
        for (offset, bytes) in (*first..).zip(entries) {
            assert!(*bytes == entry(offset), "entry {offset} is framed whole");
        }
    }
    let shared = shared(&log);
    let state = shared.state.borrow();
    assert_eq!((state.head, state.next_offset), (60, 60), "all durable");
    let info = &state.segments[&0];
    assert_eq!(
        info.index.first().copied(),
        Some(IndexPoint::start(0)),
        "the first record is indexed at the segment's start"
    );
    assert!(
        info.index.iter().all(|point| batches
            .iter()
            .any(|(start, first, _)| start.position == point.position
                && start.crc == point.crc
                && *first == point.first_offset)),
        "every index point is the start of a record"
    );
}

#[compio::test]
async fn the_cache_holds_the_bytes_written() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..250).await;
    let shared = shared(&log);
    let written = shared.state.borrow().segments[&0].written;
    let file = std::fs::read(v2_path(dir.path(), 0)).expect("the segment reads");
    let chunks = written.div_ceil(CHUNK as u64);
    assert!(chunks >= 3, "the entries span chunks");
    for index in 0..chunks {
        let chunk = shared
            .cache
            .borrow()
            .get(ChunkKey::new(0, index))
            .expect("the writer cached every chunk it wrote");
        let start = usize::try_from(index).expect("small") * CHUNK;
        assert!(
            chunk.bytes() == &file[start..start + chunk.len()],
            "chunk {index} holds the bytes on disk"
        );
    }
    let last = shared
        .cache
        .borrow()
        .get(ChunkKey::new(0, chunks - 1))
        .expect("the tail chunk");
    assert_eq!(
        last.len() as u64,
        written - (chunks - 1) * CHUNK as u64,
        "the tail chunk ends where the writing does"
    );
}

#[compio::test]
async fn a_batch_that_doesnt_fit_rolls_over_to_the_next_segment() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    // One batch, larger than a segment.
    append_all(&log, 0..800).await;
    let bases = bases(&log);
    assert!(bases.len() >= 3, "800 entries fill segments: {bases:?}");
    let mut next = 0;
    for base in &bases {
        assert_eq!(*base, next, "each segment starts after the one before");
        for (_, first, entries) in v2_batches(&log, *base).await {
            assert_eq!(first, next, "no entry is lost or repeated");
            next += entries.len() as u64;
        }
    }
    assert_eq!(next, 800, "every entry is in a segment");
    let active: Vec<bool> = shared(&log)
        .state
        .borrow()
        .segments
        .values()
        .map(|info| info.active)
        .collect();
    let (last, sealed) = active.split_last().expect("segments");
    assert!(*last, "the last segment is being written");
    assert!(
        !sealed.iter().any(|active| *active),
        "the others are sealed"
    );
    read_all(&log, 0, 800).await;
}

#[compio::test]
async fn v1_writes_a_record_per_entry_chained_across_segments() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..300).await;
    append_all(&log, 300..700).await;
    let bases = bases(&log);
    assert!(bases.len() >= 2, "the log rolled over: {bases:?}");
    log.close().await.expect("closes");

    let mut previous = 0;
    let mut offset = 0;
    for base in bases {
        assert_eq!(base, offset, "each segment starts at the next offset");
        let bytes = std::fs::read(v1_path(dir.path(), base)).expect("reads");
        assert_eq!(bytes.len() as u64, SEGMENT + 1, "a V1 file's length");
        for (_, stored, crc, payload) in v1_records(&bytes) {
            assert!(payload == entry(offset), "entry {offset}, one per record");
            assert_eq!(
                stored, previous,
                "record {offset} chains from the one before, across segments"
            );
            assert_eq!(crc, v1::checksum(previous, &payload), "its own CRC");
            previous = crc;
            offset += 1;
        }
    }
    assert_eq!(offset, 700, "every entry has a record");
}

#[compio::test]
async fn v1_chain_resumes_after_reopening() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..50).await;
    drop(log);
    let log = v1_builder(dir.path()).open().await.expect("reopens");
    append_all(&log, 50..60).await;
    log.close().await.expect("closes");
    let bytes = std::fs::read(v1_path(dir.path(), 0)).expect("reads");
    let records = v1_records(&bytes);
    assert_eq!(records.len(), 60, "both lives' records");
    assert_eq!(
        records[50].1, records[49].2,
        "the first record after reopening chains from the last before"
    );
}

#[compio::test]
async fn trim_moves_the_first_offset_with_each_segment_it_removes() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .recycle_segments(1)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..2500).await;
    let before = bases(&log);
    assert!(before.len() >= 5, "several segments to trim: {before:?}");

    // Between every two steps of the trim, the first offset is the first
    // segment's base: a cursor told to go there finds it.
    let shared = shared(&log);
    let done = Rc::new(Cell::new(false));
    let watcher = {
        let shared = shared.clone();
        let done = done.clone();
        compio::runtime::spawn(async move {
            let mut seen = Vec::new();
            while !done.get() {
                {
                    let state = shared.state.borrow();
                    let lowest = *state.segments.keys().next().expect("a segment");
                    assert_eq!(
                        state.first_offset, lowest,
                        "the first offset is never below the first segment"
                    );
                    if seen.last() != Some(&lowest) {
                        seen.push(lowest);
                    }
                }
                yield_now().await;
            }
            seen
        })
    };
    let cut = before[before.len() - 2] + 1;
    log.trim(cut).await.expect("trims");
    done.set(true);
    let seen = watcher.await.expect("the watcher finishes");

    let after = bases(&log);
    assert_eq!(
        after,
        before[before.len() - 2..],
        "the whole segments below go"
    );
    assert_eq!(
        log.first_offset(),
        after[0],
        "the first offset is the first base"
    );
    assert!(
        seen.windows(2).all(|pair| pair[0] < pair[1]),
        "the first offset only moves forward: {seen:?}"
    );
    assert_eq!(
        shared.state.borrow().spares.len(),
        1,
        "one trimmed file kept as a spare"
    );
    let names = file_names(dir.path());
    assert_eq!(
        names
            .iter()
            .filter(|name| name.starts_with("free-"))
            .count(),
        1,
        "the spare is on disk: {names:?}"
    );
    read_all(&log, after[0], 2500).await;
}

#[compio::test]
async fn trim_never_removes_the_segment_being_written() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..40).await;
    log.trim(u64::MAX).await.expect("trims");
    assert_eq!(bases(&log), [0], "the only segment is being written");
    assert_eq!(log.first_offset(), 0, "nothing was trimmed");

    append_all(&log, 40..900).await;
    let before = bases(&log);
    log.trim(before[1] - 1).await.expect("trims");
    assert_eq!(bases(&log), before, "a segment with an entry kept stays");
    log.trim(u64::MAX).await.expect("trims");
    assert_eq!(
        bases(&log),
        before[before.len() - 1..],
        "all but the segment being written"
    );
    read_all(&log, log.first_offset(), 900).await;
}

#[compio::test]
async fn v1_trim_removes_files_and_keeps_no_spare() {
    let dir = temp_dir();
    let log = v1_builder(dir.path())
        .recycle_segments(3)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1500).await;
    let before = bases(&log);
    log.trim(before[2]).await.expect("trims");
    assert_eq!(bases(&log), before[2..], "the first two segments go");
    let names = file_names(dir.path());
    for base in &before[..2] {
        assert!(
            !names.contains(&format!("{base}.txnx")) && !names.contains(&format!("{base}.idxx")),
            "segment {base} and its index are gone: {names:?}"
        );
    }
    assert!(
        !names.iter().any(|name| name.starts_with("free-")),
        "V1 files are never spares: {names:?}"
    );
    assert!(
        shared(&log).state.borrow().spares.is_empty(),
        "no spare kept"
    );
}

#[compio::test]
async fn new_segments_reuse_spares_unless_the_log_number_matches() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..800).await;
    let target = bases(&log)[1];
    drop(log);
    // A spare whose log number is the target's, and one that differs.
    let same = target + (1 << 32);
    for base in [7, same] {
        std::fs::write(spare_path(dir.path(), base), vec![0; SEGMENT as usize])
            .expect("the spare writes");
    }
    let log = builder(dir.path())
        .recycle_segments(2)
        .open()
        .await
        .expect("reopens");
    assert_eq!(
        shared(&log).state.borrow().spares,
        [7, same],
        "both spares are kept"
    );
    // Truncating to the target's base starts a new segment there.
    log.truncate(target).await.expect("truncates");
    assert!(
        shared(&log).state.borrow().spares.is_empty(),
        "both spares were taken"
    );
    let names = file_names(dir.path());
    assert!(
        !names.iter().any(|name| name.starts_with("free-")),
        "one was renamed into the segment, the other removed: {names:?}"
    );
    append_all(&log, target..target + 100).await;
    read_all(&log, 0, target + 100).await;
}

#[compio::test]
async fn entries_truncated_away_stay_gone_when_the_same_bytes_follow() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    // One record per entry; the one at 3 spans pages, so that the records
    // after it are on pages a write at the cut leaves alone.
    let large = vec![7; 12 << 10];
    for offset in 0..10 {
        let bytes = if offset == 3 {
            large.clone()
        } else {
            entry(offset)
        };
        log.append(log.next_offset(), &bytes)
            .await
            .expect("appends");
    }
    log.truncate(3).await.expect("truncates");
    // The same entry again: its record is the one the truncate cut at,
    // byte for byte, so the old records after it would chain from it.
    log.append(log.next_offset(), &large)
        .await
        .expect("appends");
    log.close().await.expect("closes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 4, "the entries truncated away stay gone");
}

#[compio::test]
async fn truncate_inside_a_record_writes_back_the_entries_before() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    append_all(&log, 10..50).await;
    log.truncate(25).await.expect("truncates");
    let shared = shared(&log);
    {
        let state = shared.state.borrow();
        assert_eq!((state.head, state.next_offset), (25, 25), "the new head");
        assert_eq!(state.generation, 1, "a truncate starts a generation");
        assert_eq!(state.ended_heads, [50], "the old head, for older appends");
        assert!(!state.truncating, "the truncate is over");
        assert!(!state.segments[&0].active, "the cut segment is sealed");
        assert!(state.segments[&10].active, "a segment at the cut batch");
    }
    // The entries the cut batch keeps are written again in a segment of
    // their own, at its first offset; the old segment ends before it.
    let firsts: Vec<u64> = v2_batches(&log, 0)
        .await
        .iter()
        .map(|(_, first, _)| *first)
        .collect();
    assert_eq!(firsts, [0], "the old segment ends before the cut batch");
    let batches = v2_batches(&log, 10).await;
    assert_eq!(batches.len(), 1, "one batch in the new segment");
    assert_eq!(batches[0].1, 10, "at the cut batch's first offset");
    assert_eq!(
        batches[0].2.len(),
        15,
        "with the entries before the new head"
    );
    assert!(
        !dir.path().join("cut.seg").exists(),
        "the file was renamed into place"
    );
    read_all(&log, 0, 25).await;
    log.close().await.expect("closes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 25, "the truncate is durable");
    read_all(&log, 0, 25).await;
}

#[compio::test]
async fn truncate_inside_the_first_record_of_a_segment_replaces_it() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    log.truncate(4).await.expect("truncates");
    assert_eq!(bases(&log), [0], "one segment still");
    let batches = v2_batches(&log, 0).await;
    assert_eq!(batches.len(), 1, "the new file holds one batch");
    assert_eq!(batches[0].2.len(), 4, "the entries before the new head");
    log.close().await.expect("closes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 4, "the truncate is durable");
    read_all(&log, 0, 4).await;
}

#[compio::test]
async fn truncate_to_a_segment_base_starts_that_segment_over() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..800).await;
    let before = bases(&log);
    let target = before[1];
    log.truncate(target).await.expect("truncates");
    assert_eq!(bases(&log), [0, target], "the later segments go");
    let shared = shared(&log);
    {
        let state = shared.state.borrow();
        let info = &state.segments[&target];
        assert!(
            info.active && info.written == 0,
            "a fresh segment at {target}"
        );
        assert!(!state.segments[&0].active, "the one before stays sealed");
    }
    assert!(
        v2_batches(&log, target).await.is_empty(),
        "the new segment holds nothing yet"
    );
    append_all(&log, target..target + 5).await;
    read_all(&log, 0, target + 5).await;
}

#[compio::test]
async fn truncate_at_the_head_does_nothing_and_past_it_is_refused() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..30).await;
    log.truncate(30).await.expect("truncates");
    assert_eq!(
        shared(&log).state.borrow().generation,
        0,
        "nothing changed, no new generation"
    );
    assert!(
        matches!(log.truncate(31).await, Err(Error::OutOfRange { head: 30 })),
        "a head past the head is refused"
    );
    assert_eq!(
        shared(&log).state.borrow().status,
        Status::Open,
        "a refused truncate doesn't stop the log"
    );
    append_all(&log, 30..35).await;
}

#[compio::test]
async fn truncate_at_or_below_the_first_offset_empties_the_log() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..1200).await;
    let first = bases(&log)[2];
    log.trim(first).await.expect("trims");
    assert_eq!(log.first_offset(), first, "trimmed to a segment base");
    log.truncate(first - 10).await.expect("truncates");
    assert_eq!(
        (log.first_offset(), log.head()),
        (first - 10, first - 10),
        "the log starts over at the new head"
    );
    assert_eq!(bases(&log), [first - 10], "one fresh segment");
    append_all(&log, first - 10..first + 10).await;
    read_all(&log, first - 10, first + 10).await;
}

#[compio::test]
async fn a_log_made_again_starts_at_its_initial_offset() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..20).await;
    log.delete().await.expect("deletes");
    let log = builder(dir.path())
        .initial_offset(5000)
        .open()
        .await
        .expect("opens");
    assert_eq!(
        (log.first_offset(), log.head()),
        (5000, 5000),
        "past the old head"
    );
    assert_eq!(bases(&log), [5000], "one segment at the new head");
    assert_eq!(
        file_names(dir.path())
            .iter()
            .filter(|name| name.ends_with(".seg") && !name.starts_with("free-"))
            .count(),
        1,
        "the old segment is gone from disk"
    );
    append_all(&log, 5000..5010).await;
    log.truncate(3).await.expect("empties the log");
    assert_eq!(
        (log.first_offset(), log.head()),
        (3, 3),
        "a truncate below the first offset empties it"
    );
    assert_eq!(shared(&log).state.borrow().generation, 1, "one generation");
}

#[compio::test]
async fn a_new_v1_log_chains_from_its_initial_crc() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..20).await;
    log.delete().await.expect("deletes");
    let log = v1_builder(dir.path())
        .initial_offset(100)
        .initial_crc(0x0102_0304)
        .open()
        .await
        .expect("opens");
    append_all(&log, 100..103).await;
    log.close().await.expect("closes");
    let bytes = std::fs::read(v1_path(dir.path(), 100)).expect("reads");
    let records = v1_records(&bytes);
    assert_eq!(records.len(), 3, "the entries of the new log");
    assert_eq!(records[0].1, 0x0102_0304, "the first chains from the seed");
}

#[compio::test]
async fn v1_truncate_in_the_segment_being_written_keeps_its_index_in_step() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..40).await;
    log.truncate(25).await.expect("truncates");
    append_all(&log, 25..30).await;
    log.close().await.expect("closes");
    let segment = std::fs::read(v1_path(dir.path(), 0)).expect("reads");
    let records = v1_records(&segment);
    assert_eq!(records.len(), 30, "the kept records and the new ones");
    let index = std::fs::read(v1_index_path(dir.path(), 0)).expect("the index reads");
    let positions = v1::decode_index(&index).expect("a valid index");
    let expected: Vec<u8> = records
        .iter()
        .flat_map(|(at, ..)| u32::try_from(*at).expect("small").to_be_bytes())
        .collect();
    assert_eq!(positions, expected, "an index position per record, no more");
    assert_eq!(
        records[25].1, records[24].2,
        "the chain goes on from the last kept record"
    );
}

#[compio::test]
async fn close_writes_the_open_batch_first() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let appends: Vec<_> = (0..20)
        .map(|offset| log.append(offset, &entry(offset)))
        .collect();
    let trim = {
        let log = log.clone();
        compio::runtime::spawn(async move { log.trim(0).await })
    };
    log.clone().close().await.expect("closes");
    for (offset, append) in (0..).zip(appends) {
        assert_eq!(
            append
                .await
                .expect("an append made before close is written")
                .offset,
            offset,
            "in order"
        );
    }
    let trimmed = trim.await.expect("the task finishes");
    assert!(
        matches!(trimmed, Ok(()) | Err(Error::Closed)),
        "a command queued with close runs first or is told the log closed: {trimmed:?}"
    );
    assert!(
        matches!(log.trim(0).await, Err(Error::Closed)),
        "a command after close is refused"
    );
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 20, "the batch is on disk");
}

#[compio::test]
async fn delete_removes_the_directory() {
    let dir = temp_dir();
    let path = dir.path().join("log");
    let log = builder(&path).open().await.expect("opens");
    append_all(&log, 0..800).await;
    log.delete().await.expect("deletes");
    assert!(!Path::new(&path).exists(), "the directory is gone");
}

#[compio::test]
async fn a_segment_whose_file_cant_be_removed_stays_in_the_log() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_dir();
    let log = builder(dir.path())
        .recycle_segments(0)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1500).await;
    let before = bases(&log);
    assert!(before.len() >= 3, "segments to trim: {before:?}");
    let names = file_names(dir.path());

    // A read-only directory: no file in it can be removed.
    let mode = |mode| std::fs::Permissions::from_mode(mode);
    std::fs::set_permissions(dir.path(), mode(0o555)).expect("read-only");
    let trimmed = log.trim(u64::MAX).await;
    std::fs::set_permissions(dir.path(), mode(0o755)).expect("writable");
    assert!(
        matches!(trimmed, Err(Error::Io(_))),
        "the trim fails: {trimmed:?}"
    );
    assert_eq!(
        bases(&log),
        before,
        "the segment is back, with those after it"
    );
    assert_eq!(log.first_offset(), 0, "and the first offset");
    assert_eq!(file_names(dir.path()), names, "no file went");
    read_all(&log, 0, 1500).await;

    log.trim(u64::MAX).await.expect("trims once it can");
    assert_eq!(
        bases(&log),
        before[before.len() - 1..],
        "all sealed segments go"
    );
}

/// The bytes written to the segment being written.
fn active_written(log: &Log) -> u64 {
    let shared = shared(log);
    let state = shared.state.borrow();
    state
        .segments
        .values()
        .find(|info| info.active)
        .expect("a segment being written")
        .written
}

/// Appends one entry at a time from `next` until the segment being written
/// is at least half full, lets the preparation run, and returns the next
/// offset.
async fn fill_to_half(log: &Log, mut next: u64) -> u64 {
    while active_written(log) < SEGMENT / 2 {
        append_all(log, next..next + 1).await;
        next += 1;
    }
    // The preparation runs on the disk, beside the writer.
    compio::time::sleep(std::time::Duration::from_millis(100)).await;
    next
}

/// Appends one entry at a time from `next` until a new segment starts.
async fn roll_over(log: &Log, mut next: u64) -> u64 {
    let before = bases(log).len();
    while bases(log).len() == before {
        append_all(log, next..next + 1).await;
        next += 1;
    }
    next
}

const NEXT: &str = "next.seg";

#[compio::test]
async fn a_new_file_is_made_ready_at_half_and_a_roll_over_renames_it() {
    for v1 in [false, true] {
        let dir = temp_dir();
        let log = if v1 {
            v1_builder(dir.path())
        } else {
            builder(dir.path()).recycle_segments(0)
        }
        .open()
        .await
        .expect("opens");
        append_all(&log, 0..2).await;
        assert!(
            !file_names(dir.path()).contains(&NEXT.to_owned()),
            "nothing is made ready before half"
        );
        let next = fill_to_half(&log, 2).await;
        assert!(
            file_names(dir.path()).contains(&NEXT.to_owned()),
            "the next file is ready at half"
        );
        let next = roll_over(&log, next).await;
        if active_written(&log) < SEGMENT / 2 {
            assert!(
                !file_names(dir.path()).contains(&NEXT.to_owned()),
                "the roll-over took it: {:?}",
                file_names(dir.path())
            );
        }
        read_all(&log, 0, next).await;
        log.close().await.expect("closes");
        assert!(
            !file_names(dir.path()).contains(&NEXT.to_owned()),
            "close removes a ready file"
        );
        let log = if v1 {
            v1_builder(dir.path())
        } else {
            builder(dir.path())
        }
        .open()
        .await
        .expect("reopens");
        assert_eq!(log.head(), next, "every entry is there");
        read_all(&log, 0, next).await;
    }
}

#[compio::test]
async fn a_v2_spare_is_made_ready_in_place_and_kept_by_close() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .recycle_segments(2)
        .open()
        .await
        .expect("opens");
    let mut next = roll_over(&log, 0).await;
    let first_sealed = bases(&log)[1];
    log.trim(first_sealed).await.expect("trims");
    let spares = shared(&log).state.borrow().spares.clone();
    assert_eq!(spares, [0], "the trimmed segment is a spare");
    next = fill_to_half(&log, next).await;
    assert!(
        shared(&log).state.borrow().spares.is_empty(),
        "the preparation took the spare"
    );
    let names = file_names(dir.path());
    assert!(
        names.contains(&"free-00000000000000000000.seg".to_owned())
            && !names.contains(&NEXT.to_owned()),
        "a spare is made ready under its own name: {names:?}"
    );
    log.close().await.expect("closes");
    let log = builder(dir.path())
        .recycle_segments(2)
        .open()
        .await
        .expect("reopens");
    assert_eq!(
        shared(&log).state.borrow().spares,
        [0],
        "the spare is still kept"
    );
    // This time the roll-over takes it.
    next = fill_to_half(&log, next).await;
    next = roll_over(&log, next).await;
    let names = file_names(dir.path());
    assert!(
        !names
            .iter()
            .any(|name| name.starts_with("free-") || name == NEXT),
        "the spare became the new segment: {names:?}"
    );
    read_all(&log, first_sealed, next).await;
}

#[compio::test]
async fn open_removes_a_next_file_left_behind() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    log.close().await.expect("closes");
    std::fs::write(dir.path().join(NEXT), vec![1; 4096]).expect("writes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert!(!file_names(dir.path()).contains(&NEXT.to_owned()));
    let next = fill_to_half(&log, 10).await;
    let next = roll_over(&log, next).await;
    read_all(&log, 0, next).await;
}

#[compio::test]
async fn truncates_keep_a_ready_file_for_the_next_roll_over() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .recycle_segments(0)
        .open()
        .await
        .expect("opens");
    let next = fill_to_half(&log, 0).await;
    log.truncate(next / 2).await.expect("truncates");
    log.truncate(0).await.expect("empties the log");
    let mut next = 0;
    next = fill_to_half(&log, next).await;
    assert!(file_names(dir.path()).contains(&NEXT.to_owned()));
    next = roll_over(&log, next).await;
    read_all(&log, 0, next).await;
    log.close().await.expect("closes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!((log.first_offset(), log.head()), (0, next));
}

#[compio::test]
async fn v1_index_is_written_beside_the_writer_and_before_close() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    let next = roll_over(&log, 0).await;
    let sealed = bases(&log)[0];
    let index = dir.path().join(format!("{sealed}.idxx"));
    // Readers use the positions in memory, written or not.
    read_all(&log, 0, next).await;
    log.close().await.expect("closes");
    let file = std::fs::read(&index).expect("close leaves the sealed segment's index");
    let positions = v1::decode_index(&file).expect("a whole index");
    assert_eq!(
        positions.len() / 4,
        usize::try_from(bases_after_close(dir.path())[1] - sealed).expect("small"),
        "one position per entry of the sealed segment"
    );
    let log = v1_builder(dir.path()).open().await.expect("reopens");
    read_all(&log, 0, next).await;
}

/// The bases of the V1 segment files in `dir`.
fn bases_after_close(dir: &Path) -> Vec<u64> {
    let mut bases: Vec<u64> = file_names(dir)
        .iter()
        .filter_map(|name| name.strip_suffix(".txnx")?.parse().ok())
        .collect();
    bases.sort_unstable();
    bases
}

#[compio::test]
async fn v1_trim_and_truncate_right_after_a_roll_over_leave_no_stray_index() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    let mut next = roll_over(&log, 0).await;
    next = roll_over(&log, next).await;
    // Trimmed while its index may still be being written.
    let second = bases(&log)[1];
    log.trim(second).await.expect("trims");
    assert!(
        !file_names(dir.path()).contains(&"0.idxx".to_owned()),
        "the trimmed segment's index is gone: {:?}",
        file_names(dir.path())
    );
    next = roll_over(&log, next).await;
    // Truncated into the segment sealed last, its index maybe in flight.
    let last_sealed = bases(&log)[bases(&log).len() - 2];
    log.truncate(last_sealed + 1).await.expect("truncates");
    log.close().await.expect("closes");
    let names = file_names(dir.path());
    for name in &names {
        if let Some(base) = name.strip_suffix(".idxx") {
            assert!(
                names.contains(&format!("{base}.txnx")),
                "no index without its segment: {names:?}"
            );
        }
    }
    let log = v1_builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), last_sealed + 1);
    read_all(&log, second, last_sealed + 1).await;
    let _ = next;
}

/// Appends `[from, to)` ten entries at a time, so that batches hold a few
/// entries each.
async fn append_tens(log: &Log, from: u64, to: u64) {
    let mut at = from;
    while at < to {
        let next = (at + 10).min(to);
        append_all(log, at..next).await;
        at = next;
    }
}

#[compio::test]
async fn truncates_into_a_segment_sealed_before_the_log_was_opened() {
    // At a batch's start, and inside one.
    for inside in [false, true] {
        let dir = temp_dir();
        let log = builder(dir.path()).open().await.expect("opens");
        append_tens(&log, 0, 800).await;
        log.close().await.expect("closes");
        // Reopened, segment 0 is sealed and was neither read nor written.
        let log = builder(dir.path()).open().await.expect("reopens");
        assert!(bases(&log).len() > 2, "several segments");
        let batches = v2_batches(&log, 0).await;
        let target = batches[2].1 + u64::from(inside);
        log.truncate(target).await.expect("truncates");
        assert_eq!(log.head(), target, "the new head");
        read_all(&log, 0, target).await;
        append_tens(&log, target, target + 30).await;
        log.close().await.expect("closes");
        let log = builder(dir.path()).open().await.expect("reopens");
        assert_eq!(
            log.head(),
            target + 30,
            "the truncate and the appends after"
        );
        read_all(&log, 0, target + 30).await;
    }
}

#[compio::test]
async fn truncates_into_a_v1_segment_sealed_before_the_log_was_opened() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_tens(&log, 0, 600).await;
    log.close().await.expect("closes");
    let log = v1_builder(dir.path()).open().await.expect("reopens");
    assert!(bases(&log).len() > 1, "several segments");
    log.truncate(5).await.expect("truncates");
    assert_eq!(log.head(), 5, "the new head");
    read_all(&log, 0, 5).await;
    log.close().await.expect("closes");
    let log = v1_builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 5, "the truncate is durable");
}

#[compio::test]
async fn a_v2_log_truncated_into_its_v1_segments_goes_on_in_v2() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_tens(&log, 0, 300).await;
    log.close().await.expect("closes");
    // Moved to V2: the V1 segments stay until trimmed.
    let log = builder(dir.path())
        .format(Format::V2)
        .open()
        .await
        .expect("moves to V2");
    log.truncate(5).await.expect("truncates");
    assert_eq!(log.head(), 5, "the new head");
    let segments: Vec<(u64, Format, bool)> = shared(&log)
        .state
        .borrow()
        .segments
        .iter()
        .map(|(base, info)| (*base, info.format, info.active))
        .collect();
    assert_eq!(
        segments,
        [(0, Format::V1, false), (5, Format::V2, true)],
        "the cut V1 segment is sealed, and V2 goes on at the head"
    );
    append_tens(&log, 5, 30).await;
    read_all(&log, 0, 30).await;
    log.close().await.expect("closes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 30, "all of it is durable");
    read_all(&log, 0, 30).await;
}

/// Makes `dir` read-only, so that no file can be made, renamed or removed
/// in it; `false` when that has no effect (as for root), and the test
/// should end.
#[cfg(unix)]
fn read_only(dir: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o500)).expect("chmod");
    let probe = dir.join("probe");
    if std::fs::write(&probe, b"").is_ok() {
        std::fs::remove_file(&probe).expect("removes the probe");
        writable(dir);
        return false;
    }
    true
}

/// Undoes [`read_only`].
#[cfg(unix)]
fn writable(dir: &Path) {
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).expect("chmod");
}

#[cfg(unix)]
#[compio::test]
async fn a_roll_over_that_cant_make_its_segment_fails_its_batch_and_goes_on() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..20).await;
    if !read_only(dir.path()) {
        return;
    }
    // Appends until one needs a new segment, which can't be made.
    let mut offset = 20;
    let failed = loop {
        match log.append(offset, &entry(offset)).await {
            Ok(_) => offset += 1,
            Err(error) => break error,
        }
        assert!(offset < 10_000, "a roll-over came");
    };
    let Error::WriteFailed(cause) = failed else {
        panic!("the append fails, and the log goes on: {failed:?}");
    };
    assert_eq!(
        cause.kind(),
        io::ErrorKind::PermissionDenied,
        "the cause is the failed write: {cause:?}"
    );
    let head = log.head();
    assert_eq!(head, offset, "what was acknowledged, and no more");
    assert!(
        matches!(
            log.append(offset, &entry(offset)).await,
            Err(Error::WriteFailed(_))
        ),
        "the roll-over fails again"
    );
    read_all(&log, 0, head).await;
    writable(dir.path());
    append_all(&log, head..head + 5).await;
    read_all(&log, 0, head + 5).await;
    log.close().await.expect("closes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(
        log.head(),
        head + 5,
        "every acknowledged entry, and no other"
    );
    read_all(&log, 0, head + 5).await;
}

#[cfg(unix)]
#[compio::test]
async fn an_automatic_trim_that_cant_remove_its_segments_leaves_them() {
    let dir = temp_dir();
    let applied = crate::CommitWatch::new(None);
    let log = builder(dir.path())
        .commit_watch(&applied)
        .open()
        .await
        .expect("opens");
    let mut head = 0;
    while bases(&log).len() < 2 {
        append_tens(&log, head, head + 50).await;
        head += 50;
    }
    if !read_only(dir.path()) {
        return;
    }
    // Every sealed segment is applied: the trimmer has the writer trim.
    applied.set(head - 1);
    // The writer runs it, and fails to remove the sealed segment.
    for _ in 0..50 {
        compio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    writable(dir.path());
    assert_eq!(log.first_offset(), 0, "the segment stays in the log");
    read_all(&log, 0, head).await;
    log.trim(head).await.expect("a later trim removes it");
    assert!(log.first_offset() > 0, "trimmed");
}

/// Flips a byte at `at` in the file at `path`.
fn damage(path: &Path, at: usize) {
    let mut bytes = std::fs::read(path).expect("reads");
    bytes[at] ^= 0xff;
    std::fs::write(path, bytes).expect("writes");
}

#[compio::test]
async fn a_truncate_into_a_damaged_segment_fails() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_tens(&log, 0, 800).await;
    let batches = v2_batches(&log, 0).await;
    log.close().await.expect("closes");
    // A byte of the third batch's payload, in a segment sealed before the
    // log is opened again: only a truncate into it reads it.
    let third = usize::try_from(batches[2].0.position).expect("small");
    damage(&v2_path(dir.path(), 0), third + 20);
    let log = builder(dir.path()).open().await.expect("reopens");
    let truncated = log.truncate(batches[3].1 + 1).await;
    assert!(
        matches!(truncated, Err(Error::Corrupt { segment: 0, .. })),
        "the truncate finds the damage: {truncated:?}"
    );
}

#[compio::test]
async fn a_truncate_into_a_damaged_v1_record_fails() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_tens(&log, 0, 600).await;
    log.close().await.expect("closes");
    // The record of entry 9, the last one a truncate to 10 keeps.
    let path = v1_path(dir.path(), 0);
    let records = v1_records(&std::fs::read(&path).expect("reads"));
    damage(&path, records[9].0 + 14);
    let log = v1_builder(dir.path()).open().await.expect("reopens");
    let truncated = log.truncate(10).await;
    assert!(
        matches!(truncated, Err(Error::Corrupt { segment: 0, .. })),
        "the truncate finds the damage: {truncated:?}"
    );
}

/// Whether `error` is the failure a writer panic leaves.
fn panicked(error: &Error) -> bool {
    matches!(error, Error::Failed(cause) if cause.to_string().contains("panicked"))
}

#[compio::test]
async fn a_writer_panic_stops_the_log_with_its_cause() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..3).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let shared = shared(&log);
    let pending = log.append(log.next_offset(), b"not written");
    log.inject_writer_panic();
    // A command queued behind the panic, which no one will run.
    let queued = Rc::new(Reply::new());
    {
        let mut state = shared.state.borrow_mut();
        state.rewinds += 1;
        state.commands.push_back(Command::Truncate {
            head: 1,
            reset: None,
            reply: queued.clone(),
        });
    }
    let pending = pending.await;
    assert!(
        pending.as_ref().is_err_and(panicked),
        "the append not yet written fails with the panic: {pending:?}"
    );
    let queued = queued.wait().await;
    assert!(
        queued.as_ref().is_err_and(panicked),
        "the command waiting for the writer fails: {queued:?}"
    );
    assert!(shared.state.borrow().writer_stopped, "the writer is gone");
    let late = log.append(log.next_offset(), b"late").await;
    assert!(
        late.as_ref().is_err_and(panicked),
        "later appends: {late:?}"
    );
    let truncate = log.truncate(1).await;
    assert!(
        truncate.as_ref().is_err_and(panicked),
        "truncates: {truncate:?}"
    );
    let trim = log.trim(1).await;
    assert!(trim.as_ref().is_err_and(panicked), "trims: {trim:?}");
    for offset in 0..3 {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "what was durable is still read");
    }
    let at_head = cursor.next().await;
    assert!(
        at_head.as_ref().is_err_and(panicked),
        "a cursor at the head fails"
    );
    let closed = log.clone().close().await;
    assert!(closed.as_ref().is_err_and(panicked), "close: {closed:?}");
    drop(cursor);
    drop(log);
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 3, "every durable entry is there");
    log.close().await.expect("closes");
}

#[compio::test]
async fn a_writer_panic_fails_the_command_it_was_running() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    // The panic happens while the writer runs a command whose caller
    // waits: the writer answers it as it is dropped.
    let reply = Rc::new(Reply::new());
    let writer = Writer {
        shared: Rc::downgrade(&shared),
        work: shared.work.clone(),
        active: None,
        format: Format::V2,
        record: RecordWriter::new(0),
        chain: 0,
        positions: Vec::new(),
        tail: None,
        framed: Vec::new(),
        next: None,
        dir_sync: None,
        index_write: None,
        damage: None,
        in_flight: Some(reply.clone()),
        finished: false,
    };
    drop(writer);
    let result = reply.wait().await;
    assert!(
        result.as_ref().is_err_and(panicked),
        "the caller learns of it: {result:?}"
    );
    let finished = Writer {
        shared: Rc::downgrade(&shared),
        work: shared.work.clone(),
        active: None,
        format: Format::V2,
        record: RecordWriter::new(0),
        chain: 0,
        positions: Vec::new(),
        tail: None,
        framed: Vec::new(),
        next: None,
        dir_sync: None,
        index_write: None,
        damage: None,
        in_flight: None,
        finished: true,
    };
    let status = shared.state.borrow().status;
    drop(finished);
    assert_eq!(
        shared.state.borrow().status,
        status,
        "a writer that returned changes nothing when dropped"
    );
}

#[compio::test]
async fn a_trim_goes_no_further_than_the_applied_offset() {
    let dir = temp_dir();
    let applied = crate::CommitWatch::new(None);
    let log = builder(dir.path())
        .commit_watch(&applied)
        .open()
        .await
        .expect("opens");
    let next = roll_over(&log, 0).await;
    roll_over(&log, next).await;
    let all = bases(&log);
    assert_eq!(all.len(), 3, "two sealed segments: {all:?}");
    log.trim(u64::MAX).await.expect("trims");
    assert_eq!(bases(&log), all, "nothing applied: nothing goes");
    applied.set(all[1] - 2);
    log.trim(u64::MAX).await.expect("trims");
    assert_eq!(bases(&log), all, "the first segment is not all applied");
    applied.set(all[1] - 1);
    log.trim(u64::MAX).await.expect("trims");
    assert_eq!(bases(&log), all[1..], "now it is");
    applied.set(all[2] + 5);
    log.trim(u64::MAX).await.expect("trims");
    assert_eq!(bases(&log), all[2..], "the segment being written stays");
}

/// A writer for `shared` that runs nothing: for the tests that call its
/// methods one at a time.
fn idle_writer(shared: &Rc<Shared>) -> Writer {
    Writer {
        shared: Rc::downgrade(shared),
        work: shared.work.clone(),
        active: None,
        format: Format::V2,
        record: RecordWriter::new(0),
        chain: 0,
        positions: Vec::new(),
        tail: None,
        framed: Vec::new(),
        next: None,
        dir_sync: None,
        index_write: None,
        damage: None,
        in_flight: None,
        finished: false,
    }
}

#[compio::test]
async fn a_writer_whose_log_is_gone_ends() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let mut writer = idle_writer(&shared(&log));
    writer.shared = std::rc::Weak::new();
    writer.run().await;
    log.close().await.expect("closes");
}

#[compio::test]
async fn commands_queued_behind_a_close_fail_closed() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let close = Rc::new(Reply::new());
    let second = Rc::new(Reply::new());
    let trim = Rc::new(Reply::new());
    {
        let mut state = shared.state.borrow_mut();
        state.commands.push_back(Command::Close {
            delete: false,
            reply: close.clone(),
        });
        state.commands.push_back(Command::Close {
            delete: false,
            reply: second.clone(),
        });
        state.commands.push_back(Command::AutoTrim {
            before: 1,
            generation: 0,
        });
        state.commands.push_back(Command::Trim(1, trim.clone()));
    }
    shared.work.notify();
    close.wait().await.expect("the first close closes");
    assert!(
        matches!(second.wait().await, Err(Error::Closed)),
        "a second close"
    );
    assert!(matches!(trim.wait().await, Err(Error::Closed)), "a trim");
}

#[compio::test]
async fn a_full_disk_ends_the_generation_of_the_appends_not_written() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..3).await;
    let shared = shared(&log);
    let mut writer = idle_writer(&shared);
    writer.disk_full(&shared);
    {
        let state = shared.state.borrow();
        assert!(
            matches!(
                state.dropped_generations.as_slice(),
                [(0, Dropped::DiskFull)]
            ),
            "generation 0 ran out"
        );
        assert_eq!(state.generation, 1, "a new one goes on");
        assert!(
            matches!(state.dropped(0), Error::DiskFull),
            "its appends were dropped for a full disk"
        );
    }
    let next = log
        .append(log.next_offset(), b"next")
        .await
        .expect("the log goes on");
    assert_eq!(next.offset, 3, "at the head");
}

#[compio::test]
async fn a_directory_sync_that_stopped_is_an_error() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let mut writer = idle_writer(&shared(&log));
    writer.dir_sync = Some(compio::runtime::spawn(async {
        panic!("the sync task stops");
    }));
    let synced = writer.dir_synced().await;
    assert!(
        matches!(&synced, Err(Error::Io(error)) if error.to_string().contains("stopped")),
        "{synced:?}"
    );
    assert!(writer.dir_synced().await.is_ok(), "none left to wait for");
}

#[compio::test]
async fn an_index_taken_back_is_removed() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let mut writer = idle_writer(&shared);
    writer.take_back_index(&shared).await;
    let base = 900;
    let segment = AnySegment::create(
        dir.path(),
        &Format::V1.segment_path(dir.path(), base),
        base,
        SEGMENT + 1,
        shared.direct,
        None,
    )
    .await
    .expect("makes a segment");
    let index = v1_index_path(dir.path(), base);
    std::fs::write(&index, [0; 8]).expect("writes an index");
    writer.active = Some(segment);
    writer.index_write = Some(compio::runtime::spawn(async { Ok(()) }));
    writer.take_back_index(&shared).await;
    assert!(!index.exists(), "the segment being written has no index");
    assert!(writer.index_write.is_none(), "the write was awaited");
}

/// A reset while a V2 log keeps spares and has its next file made ready:
/// the new segment takes a spare unless its log number matches the new
/// base's (that one is removed), the file made ready serves the next
/// roll-over, and the new log reads back after reopening. A V1 log made
/// ready a new file, which serves it too.
#[compio::test]
async fn a_reset_keeps_spares_and_the_next_file_sensibly() {
    for v1 in [false, true] {
        let dir = temp_dir();
        let open = || {
            if v1 {
                v1_builder(dir.path())
            } else {
                builder(dir.path()).recycle_segments(3)
            }
        };
        let log = open().open().await.expect("opens");
        let mut next = roll_over(&log, 0).await;
        next = roll_over(&log, next).await;
        next = roll_over(&log, next).await;
        let all = bases(&log);
        log.trim(all[2]).await.expect("trims");
        fill_to_half(&log, next).await;
        let spares = shared(&log).state.borrow().spares.clone();
        assert!(
            shared(&log).state.borrow().next_file,
            "v1 {v1}: the next file is ready"
        );
        // A base whose log number is a spare's left.
        let offset = if v1 {
            90_000
        } else {
            assert_eq!(spares.len(), 1, "one spare left, one made ready");
            spares[0] + (1 << 32)
        };
        log.reset(offset, 1).await.expect("resets");
        assert_eq!(bases(&log), [offset], "one new segment");
        let names = file_names(dir.path());
        for spare in &spares {
            assert!(
                !names.contains(&format!("free-{spare:020}.seg")),
                "the spare with the new base's log number went: {names:?}"
            );
        }
        let no_spare = shared(&log).state.borrow().spares.is_empty();
        assert!(no_spare, "v1 {v1}: no spare kept");
        assert!(
            shared(&log).state.borrow().next_file,
            "v1 {v1}: the next file is still ready"
        );
        let mut next = roll_over(&log, offset).await;
        next = roll_over(&log, next).await;
        read_all(&log, offset, next).await;
        log.close().await.expect("closes");
        let log = open().open().await.expect("reopens");
        assert_eq!((log.first_offset(), log.head()), (offset, next), "kept");
        read_all(&log, offset, next).await;
        log.close().await.expect("closes");
    }
}
