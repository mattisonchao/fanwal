use super::*;

fn point(first_offset: u64, position: u64) -> IndexPoint {
    IndexPoint {
        first_offset,
        position,
        crc: u32::try_from(first_offset).expect("small"),
    }
}

/// A state whose segments start at `bases`, none of them open.
fn state_with(bases: &[u64]) -> State {
    State {
        status: Status::Open,
        failure: None,
        writer_stopped: false,
        first_offset: bases.first().copied().unwrap_or(0),
        head: 0,
        next_offset: 0,
        open_batch: None,
        open_checksums: None,
        segments: bases
            .iter()
            .map(|base| (*base, SegmentInfo::sealed(Format::V2)))
            .collect(),
        spares: Vec::new(),
        next_file: false,
        commands: VecDeque::new(),
        generation: 0,
        ended_heads: Vec::new(),
        disk_full_generations: Vec::new(),
        truncating: false,
        rewinds: 0,
        auto_trim: false,
        deleting: false,
        loading: HashMap::new(),
        joined: HashMap::new(),
    }
}

#[test]
fn add_point_keeps_one_point_per_block() {
    let block = BLOCK_SIZE as u64;
    let mut info = SegmentInfo::sealed(Format::V2);
    info.add_point(point(0, 0));
    info.add_point(point(3, 100));
    info.add_point(point(7, block + 5));
    info.add_point(point(9, block + 900));
    info.add_point(point(12, 3 * block));
    assert_eq!(
        info.index,
        [point(0, 0), point(7, block + 5), point(12, 3 * block)],
        "a point in the block of the last one adds nothing"
    );
}

#[test]
fn add_point_ignores_a_point_before_the_last() {
    let block = BLOCK_SIZE as u64;
    let mut info = SegmentInfo::sealed(Format::V1);
    info.add_point(point(10, 2 * block));
    info.add_point(point(1, 0));
    info.add_point(point(10, 2 * block));
    assert_eq!(
        info.index,
        [point(10, 2 * block)],
        "a point at or before the last position is already covered"
    );
}

#[test]
fn point_for_finds_the_last_point_at_or_before_an_offset() {
    let block = BLOCK_SIZE as u64;
    let mut info = SegmentInfo::sealed(Format::V2);
    assert_eq!(info.point_for(5), None, "an empty index has no point");
    for (at, first) in [10, 20, 30].into_iter().enumerate() {
        info.add_point(point(first, at as u64 * block));
    }
    assert_eq!(info.point_for(9), None, "nothing starts at or before 9");
    assert_eq!(
        info.point_for(10),
        Some(point(10, 0)),
        "a point at the offset"
    );
    assert_eq!(
        info.point_for(25),
        Some(point(20, block)),
        "the point before"
    );
    assert_eq!(
        info.point_for(u64::MAX),
        Some(point(30, 2 * block)),
        "the last point covers everything after it"
    );
}

#[test]
fn start_depends_on_the_format() {
    let v1 = SegmentInfo::sealed(Format::V1).start(700);
    assert_eq!(
        v1,
        IndexPoint {
            first_offset: 700,
            position: 0,
            crc: 0
        },
        "a V1 segment starts at its base with no chain value"
    );
    let v2 = SegmentInfo::sealed(Format::V2).start(700);
    assert_eq!(v2, IndexPoint::start(700), "V2 starts from the seed");
    assert_eq!(
        v2.crc,
        chain_seed(log_number(700)),
        "a V2 segment's chain starts from its log number's seed"
    );
    assert_ne!(
        IndexPoint::start(700).crc,
        IndexPoint::start(701).crc,
        "segments with other bases start their chains apart"
    );
}

#[test]
fn a_sealed_segment_is_neither_written_nor_damaged() {
    let info = SegmentInfo::sealed(Format::V1);
    assert_eq!(info.format, Format::V1, "it keeps its format");
    assert!(
        !info.active && !info.damaged && info.reader.is_none(),
        "a sealed segment found on disk is opened on its first read"
    );
    assert_eq!(
        info.written, 0,
        "only the segment being written counts bytes"
    );
    assert!(info.index.is_empty(), "its index fills as it is read");
}

#[test]
fn next_segment_is_the_base_after() {
    let state = state_with(&[0, 100, 250]);
    assert_eq!(state.next_segment(0), Some(100), "after the first");
    assert_eq!(state.next_segment(50), Some(100), "from inside a segment");
    assert_eq!(
        state.next_segment(100),
        Some(250),
        "never the segment itself"
    );
    assert_eq!(state.next_segment(250), None, "nothing after the last");
    assert_eq!(
        state.next_segment(u64::MAX),
        None,
        "the largest base doesn't overflow"
    );
    assert_eq!(state_with(&[]).next_segment(0), None, "no segments");
}

#[test]
fn storage_bytes_are_the_chunk_or_the_copy() {
    let chunk = Rc::new(Chunk::from_vec(ChunkKey::new(0, 0), vec![1, 2, 3]));
    let shared = Storage::Chunk(chunk.clone());
    assert_eq!(shared.bytes(), [1, 2, 3], "a chunk's bytes, not copied");
    assert!(
        std::ptr::eq(shared.bytes(), chunk.bytes()),
        "storage in a chunk points into the chunk"
    );
    let owned = Storage::Owned(Rc::new(vec![4, 5]));
    assert_eq!(owned.bytes(), [4, 5], "a copy's own bytes");
}

#[test]
fn trim_point_is_the_first_segment_a_trim_keeps() {
    let mut state = state_with(&[0, 100, 200, 300]);
    state
        .segments
        .get_mut(&300)
        .expect("the last segment")
        .active = true;
    assert_eq!(state.trim_point(0), None, "nothing below 0");
    assert_eq!(state.trim_point(100), Some(100), "0..100 goes at 100");
    assert_eq!(state.trim_point(150), Some(100), "100..200 still holds 150");
    assert_eq!(state.trim_point(201), Some(200), "200..300 holds 200");
    assert_eq!(
        state.trim_point(u64::MAX),
        Some(300),
        "everything but the segment being written"
    );
}

#[test]
fn failing_keeps_the_first_cause_and_drops_the_open_batch() {
    let mut state = state_with(&[0]);
    state.open_batch = Some(BatchBuilder::new(0));
    let first = Arc::new(io::Error::other("first"));
    state.fail(first.clone());
    assert_eq!(state.status, Status::Failed, "the log stopped");
    assert!(state.open_batch.is_none(), "what wasn't written is dropped");
    state.fail(Arc::new(io::Error::other("second")));
    let Error::Failed(cause) = state.failed() else {
        panic!("a failed log fails calls with Failed");
    };
    assert!(Arc::ptr_eq(&cause, &first), "the first cause stays");
}

#[test]
fn an_ended_generation_tells_why_its_entries_were_dropped() {
    let mut state = state_with(&[0]);
    state.head = 5;
    state.disk_full_generations.push(1);
    assert!(
        matches!(state.dropped(0), Error::OutOfRange { head: 5 }),
        "a truncate dropped them"
    );
    assert!(
        matches!(state.dropped(1), Error::DiskFull),
        "the disk had no room for them"
    );
}
