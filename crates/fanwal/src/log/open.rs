use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Instant;

use fanwal_cache::{Chunk, ChunkKey};
use fanwal_codec::{RecordWriter, decode_batch, log_number};
use fanwal_segment::{
    AnySegment, FileName, Segment, list_dir, parse_file_name, resolve_io_mode, spare_path,
};

use crate::error::Error;
use crate::log::Log;
use crate::log::Options;
use crate::metrics::{LogCache, LogMetrics, Meter};
use crate::read::Scanner;
use crate::state::Signal;
use crate::state::{IndexPoint, SegmentInfo, Shared, State, Status};
use crate::write::Writer;

/// Opens the log in `dir`: finds its segments, scans the last one to find
/// where the data ends, warms the cache with what it read, and starts the
/// writer coroutine.
pub(crate) async fn open(dir: PathBuf, options: Options) -> Result<Log, Error> {
    if compio::runtime::Runtime::try_current().is_none() {
        return Err(Error::NoRuntime);
    }
    options.validate()?;
    let meter = Meter::new(&dir, &options);
    let metrics = LogMetrics::new(&meter, options.memory_limit);
    let started = metrics.recovery_duration.start();
    compio::fs::create_dir_all(&dir).await?;
    let direct = resolve_io_mode(&dir, options.io_mode).await?;

    let mut bases = Vec::new();
    let mut spares = Vec::new();
    for name in list_dir(&dir).await? {
        match name.to_str().and_then(parse_file_name) {
            Some(FileName::Segment(base)) => bases.push(base),
            Some(FileName::Spare(base)) => spares.push(base),
            None => {}
        }
    }
    bases.sort_unstable();
    spares.sort_unstable();
    while spares.len() > options.recycle_segments {
        let base = spares.pop().expect("more spares than kept");
        compio::fs::remove_file(spare_path(&dir, base)).await?;
    }

    let chunk_size = options.chunk_size;
    let chunk_size_u64 = options.chunk_size_u64();
    let (mut segment, created) = match bases.last() {
        Some(last) => (
            AnySegment::open(&dir, *last, options.segment_size, direct, options.sync).await?,
            false,
        ),
        None => (
            AnySegment::create(&dir, 0, options.segment_size, direct, options.sync, None).await?,
            true,
        ),
    };
    let base = segment.base_offset();
    let first_offset = bases.first().copied().unwrap_or(base);

    // Scan the last segment to its end.
    let mut info = SegmentInfo {
        reader: Some(segment.reader()),
        written: 0,
        active: true,
        index: Vec::new(),
    };
    let mut last_offset = None;
    let mut kept = VecDeque::new();
    let mut end = (0, IndexPoint::start(base).crc);
    if !created {
        let keep = (options.memory_limit / chunk_size).max(2);
        let mut scanner = Scanner::new(
            segment.reader(),
            base,
            chunk_size,
            options.segment_size,
            IndexPoint::start(base),
            keep,
        );
        let mut expected = base;
        while let Some(record) = scanner.next_record().await? {
            let corrupt = Error::Corrupt {
                segment: base,
                position: record.start.position,
            };
            let batch = decode_batch(&record.payload).map_err(|_| corrupt)?;
            if batch.first_offset != expected || batch.entries.is_empty() {
                return Err(Error::Corrupt {
                    segment: base,
                    position: record.start.position,
                });
            }
            let mut point = record.start;
            point.first_offset = batch.first_offset;
            info.add_point(point);
            expected = batch.first_offset + batch.entries.len() as u64;
            last_offset = Some(expected - 1);
        }
        end = scanner.end();
        kept = scanner.take_kept();
        let (reads, bytes) = scanner.reads();
        metrics.disk_read(reads, bytes);
    }
    let written = end.0;
    segment.restore(written, last_offset).await?;
    info.written = written;
    let head = last_offset.map_or(base, |last| last + 1);

    let mut segments = BTreeMap::new();
    for other in bases.iter().filter(|other| **other != base) {
        segments.insert(*other, SegmentInfo::sealed());
    }
    segments.insert(base, info);

    let mut cache = LogCache::new(&meter, options.memory_limit, options.cursor_ttl);
    let now = Instant::now();
    let mut tail = None;
    let tail_index = written / chunk_size_u64;
    let tail_partial = written % chunk_size_u64 != 0;
    for (index, mut bytes) in kept {
        let start = index * chunk_size_u64;
        if start >= written {
            continue;
        }
        let valid = usize::try_from(written - start)
            .unwrap_or(usize::MAX)
            .min(chunk_size);
        bytes.truncate(valid);
        let chunk = cache.insert(
            Rc::new(Chunk::from_vec(ChunkKey::new(base, index), bytes)),
            now,
        );
        if tail_partial && index == tail_index {
            tail = Some(chunk);
        }
    }
    if tail_partial && tail.is_none() {
        let start = tail_index * chunk_size_u64;
        let mut bytes = segment.reader().read(start, chunk_size).await?;
        metrics.disk_read(1, bytes.len() as u64);
        bytes.truncate(usize::try_from(written - start).expect("inside a chunk"));
        let chunk = Rc::new(Chunk::from_vec(ChunkKey::new(base, tail_index), bytes));
        tail = Some(cache.insert(chunk, now));
    }

    let record = RecordWriter::resume(log_number(base), written, end.1);
    let shared = Rc::new(Shared {
        dir,
        options,
        direct,
        state: RefCell::new(State {
            status: Status::Open,
            first_offset,
            head,
            next_offset: head,
            open_batch: None,
            segments,
            spares,
            commands: VecDeque::new(),
            generation: 0,
            ended_heads: Vec::new(),
            truncating: false,
            loading: HashMap::new(),
        }),
        cache: RefCell::new(cache),
        metrics,
        head: Rc::new(Signal::new()),
        work: Rc::new(Signal::new()),
        task: RefCell::new(None),
    });
    shared.files_changed();
    let writer = Writer::new(&shared, segment, record, tail);
    let task = compio::runtime::spawn(writer.run());
    *shared.task.borrow_mut() = Some(task);
    shared.metrics.recovery_duration.finish(started);
    Ok(Log::new(shared))
}
