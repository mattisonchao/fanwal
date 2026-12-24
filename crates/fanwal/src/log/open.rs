use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::rc::Rc;

use fanwal_cache::{Chunk, ChunkKey};
use fanwal_codec::v1;
use fanwal_segment::{
    FileName, Segment, cut_path, list_dir, next_path, old_v1_reset_path, parse_file_name,
    remove_file_if_exists, resolve_io_mode, spare_path, sync_dir, v0_index_path, v0_segment_path,
    v1_index_path, write_index_file,
};

use crate::error::Error;
use crate::log::Log;
use crate::log::recover::{
    Recovered, SealedError, load_sealed_v0, load_sealed_v1, recover_v1, recover_v2,
};
use crate::log::{Format, HookEvent, HookQueue, Options, Recovery, Watches, remove_leftovers};
use crate::metrics::{LogCache, LogMetrics, Meter};
use crate::state::Signal;
use crate::state::{SegmentInfo, Shared, State, Status};
use crate::write::{Writer, supervise};

/// The segment files found in a log's directory, by base offset.
#[derive(Default)]
struct Listing {
    /// Segments of the Go WAL's format before V1 (`.txn`), read only.
    v0: Vec<u64>,
    v1: Vec<u64>,
    v2: Vec<u64>,
    spares: Vec<u64>,
    /// The segment a reset made, waiting to take its name: its base, its
    /// format and where it is.
    reset: Option<(u64, Format, PathBuf)>,
}

/// Opens the log in `dir`: finds its segments, reads the sealed V1
/// segments' indexes, scans the last segment to find where the data ends,
/// moves a V1 log to V2 when asked, warms the cache with what it read, and
/// starts the writer coroutine.
pub(crate) async fn open(dir: PathBuf, options: Options) -> Result<Log, Error> {
    if compio::runtime::Runtime::try_current().is_none() {
        return Err(Error::NoRuntime);
    }
    options.validate()?;
    let mut options = options;
    // Held from here on, and let go of if opening fails.
    let watches = Watches::hold(&mut options)?;
    let barrier = watches.barrier();
    let buffer = options.buffer();
    let meter = Meter::new(&dir, &options);
    let metrics = LogMetrics::new(&meter, buffer.inner().permits().limit());
    let started = metrics.recovery_duration.start();
    // A delete of this log that failed or crashed left its files under
    // another name: finish it, so the space comes back.
    remove_leftovers(&dir).await?;
    fanwal_segment::create_dir_durable(&dir).await?;
    let direct = resolve_io_mode(&dir, options.io_mode).await?;

    let mut listing = Listing::default();
    for name in list_dir(&dir).await? {
        let Some(name) = name.to_str() else {
            continue;
        };
        match parse_file_name(name) {
            Some(FileName::Segment(base)) => listing.v2.push(base),
            Some(FileName::Spare(base)) => listing.spares.push(base),
            Some(FileName::V1Segment(base)) => listing.v1.push(base),
            Some(FileName::V0Segment(base)) => listing.v0.push(base),
            Some(FileName::Reset(base)) => {
                listing.reset = Some((base, Format::V2, Format::V2.reset_path(&dir, base)));
            }
            Some(FileName::V1Reset(base)) => {
                listing.reset = Some((base, Format::V1, Format::V1.reset_path(&dir, base)));
            }
            Some(FileName::OldV1Reset(base)) => {
                listing.reset = Some((base, Format::V1, old_v1_reset_path(&dir, base)));
            }
            Some(FileName::V1Index(_) | FileName::V0Index(_)) | None => {}
        }
    }
    // A next segment file a crash left behind was never named after a
    // segment: nothing in it was acknowledged.
    remove_file_if_exists(&next_path(&dir)).await?;
    // The same for the file a truncate writes the entries it keeps into:
    // that truncate never happened.
    remove_file_if_exists(&cut_path(&dir)).await?;
    if let Some((base, format, path)) = listing.reset.take() {
        finish_reset(&dir, &mut listing, base, format, &path).await?;
    }
    let holds_v2 = !(listing.v2.is_empty() && listing.spares.is_empty());
    let holds_v1 = !(listing.v1.is_empty() && listing.v0.is_empty());
    // Spares alone hold no entry: the log is made anew.
    let created = listing.v2.is_empty() && !holds_v1;
    options.format = match options.requested_format {
        Some(Format::V1) if holds_v2 => {
            return Err(Error::InvalidOption {
                name: "format",
                reason: format!(
                    "{} holds V2 segments, and a log never goes back from V2 to V1",
                    dir.display()
                ),
            });
        }
        Some(format) => format,
        None if holds_v1 && !holds_v2 => Format::V1,
        None => Format::V2,
    };
    options.validate_format(options.format)?;
    listing.v1.sort_unstable();
    listing.v2.sort_unstable();
    listing.spares.sort_unstable();
    // A V1 segment at or after the first V2 one is the empty one a
    // migration to V2 was removing when it crashed (see `migrate`).
    while let (Some(&v1), Some(&v2)) = (listing.v1.last(), listing.v2.first())
        && v1 >= v2
    {
        remove_empty_v1(&dir, v1).await?;
        listing.v1.pop();
    }
    listing.v0.sort_unstable();
    let newer = listing.v1.first().into_iter().chain(listing.v2.first());
    if let Some(&first_newer) = newer.min() {
        // A segment of the format before V1 at the base of a newer one is
        // the empty one sealing it was removing when it crashed (see
        // `seal_v0_tail`); any other one after a newer segment isn't a log
        // the Go WAL or fanwal writes.
        while let Some(&v0) = listing.v0.last()
            && v0 >= first_newer
        {
            if !listing.v1.contains(&v0) && !listing.v2.contains(&v0) {
                return Err(Error::UnsupportedFormat {
                    file: v0_segment_path(&dir, v0),
                });
            }
            remove_v0(&dir, v0).await?;
            listing.v0.pop();
        }
    }
    while listing.spares.len() > options.recycle_segments {
        let base = listing.spares.pop().expect("more spares than kept");
        compio::fs::remove_file(spare_path(&dir, base)).await?;
    }

    let mut segments = BTreeMap::new();
    let mut tail = if let Some(last) = listing.v2.last() {
        recover_v2(&dir, *last, Some(barrier), &options, direct, &metrics).await?
    } else if created {
        let seed = options.initial_crc.unwrap_or(0);
        create_tail(
            &dir,
            options.initial_offset,
            seed,
            &options,
            direct,
            &metrics,
        )
        .await?
    } else {
        // The last V1 segment is the one being written. The one before it
        // (V1, or before V1, whose chain ends at 0) seeds its chain; when
        // that one holds no entry, the last one was never acknowledged
        // either and goes. With no segment before it, a log that holds no
        // entry starts its chain from `initial_crc` when it is given.
        let mut seed = options.initial_crc.unwrap_or(0);
        while let Some(&last) = listing.v1.last() {
            let loaded = match listing.v1.len() {
                1 => match listing.v0.last() {
                    Some(&before) => {
                        let loaded = load_sealed_v0(&dir, before, &options, direct, &metrics).await;
                        loaded.map(|sealed| (before, sealed))
                    }
                    None => break,
                },
                len => {
                    let before = listing.v1[len - 2];
                    let loaded = load_sealed_v1(&dir, before, &options, direct, &metrics).await;
                    loaded.map(|sealed| (before, sealed))
                }
            };
            match loaded {
                Ok((before, sealed)) => {
                    seed = sealed.last_crc;
                    segments.insert(before, sealed.info);
                    break;
                }
                Err(SealedError::Empty) => {
                    remove_file_if_exists(&v1_index_path(&dir, last)).await?;
                    compio::fs::remove_file(Format::V1.segment_path(&dir, last)).await?;
                    sync_dir(&dir).await?;
                    listing.v1.pop();
                }
                Err(SealedError::Failed(error)) => return Err(error),
            }
        }
        match listing.v1.pop() {
            Some(last) => {
                recover_v1(&dir, last, seed, Some(barrier), &options, direct, &metrics).await?
            }
            None => {
                let last = listing.v0.pop().expect("a segment before V1");
                seal_v0_tail(&dir, last, &mut segments, &options, direct, &metrics).await?
            }
        }
    };

    // The other sealed V1 segments, and those before V1; one that can't be
    // read stays listed and fails the reads that reach it.
    for base in &listing.v1 {
        if segments.contains_key(base) {
            continue;
        }
        let info = match load_sealed_v1(&dir, *base, &options, direct, &metrics).await {
            Ok(sealed) => sealed.info,
            Err(_) => {
                let mut info = SegmentInfo::sealed(Format::V1);
                info.damaged = true;
                info
            }
        };
        segments.insert(*base, info);
    }
    for base in &listing.v0 {
        if segments.contains_key(base) {
            continue;
        }
        let info = match load_sealed_v0(&dir, *base, &options, direct, &metrics).await {
            Ok(sealed) => sealed.info,
            Err(_) => {
                let mut info = SegmentInfo::sealed_v0();
                info.damaged = true;
                info
            }
        };
        segments.insert(*base, info);
    }
    let tail_base = tail.segment.base_offset();
    for base in listing.v2.iter().filter(|base| **base != tail_base) {
        segments.insert(*base, SegmentInfo::sealed(Format::V2));
    }

    if options.format == Format::V2 && tail.resume.format == Format::V1 {
        tail = migrate(&dir, tail, &mut segments, &options, direct, &metrics).await?;
    }

    let base = tail.segment.base_offset();
    let head = tail.head();
    let written = tail.info.written;
    let first_offset = segments.keys().next().copied().unwrap_or(base).min(base);
    let recovery = Recovery {
        head,
        dropped_bytes: tail.dropped,
        created,
    };
    let Recovered {
        segment,
        info,
        kept,
        resume,
        ..
    } = tail;
    segments.insert(base, info);

    let chunk_size_u64 = options.chunk_size_u64();
    let mut cache = LogCache::new(&meter, buffer.inner(), options.cursor_ttl);
    let now = crate::state::now();
    let mut tail_chunk = None;
    let tail_index = written / chunk_size_u64;
    // The writer goes on in a partial last chunk; one written with a larger
    // segment size has no room left, and rolls over at its next append.
    let tail_partial = written % chunk_size_u64 != 0 && written < options.segment_size;
    for (index, mut bytes) in kept {
        let start = index * chunk_size_u64;
        if start >= written {
            continue;
        }
        let valid = usize::try_from(written - start)
            .unwrap_or(usize::MAX)
            .min(options.tail_chunk_len(index, written));
        bytes.truncate(valid);
        let chunk = cache.insert(
            Rc::new(Chunk::from_vec(ChunkKey::new(base, index), bytes)),
            now,
        );
        if tail_partial && index == tail_index {
            tail_chunk = Some(chunk);
        }
    }
    if tail_partial && tail_chunk.is_none() {
        let start = tail_index * chunk_size_u64;
        let mut bytes = segment
            .reader()
            .read(start, options.chunk_len(tail_index))
            .await?;
        metrics.disk_read(1, bytes.len() as u64);
        bytes.truncate(usize::try_from(written - start).expect("inside a chunk"));
        let chunk = Rc::new(Chunk::from_vec(ChunkKey::new(base, tail_index), bytes));
        tail_chunk = Some(cache.insert(chunk, now));
    }

    let hooks = options.hooks.take();
    let shared = Rc::new(Shared {
        dir,
        max_entry: options.max_entry(),
        options,
        direct,
        state: RefCell::new(State {
            status: Status::Open,
            failure: None,
            writer_stopped: false,
            first_offset,
            head,
            next_offset: head,
            open_batch: None,
            open_checksums: None,
            segments,
            spares: listing.spares,
            next_file: false,
            commands: VecDeque::new(),
            generation: 0,
            ended_heads: Vec::new(),
            dropped_generations: Vec::new(),
            truncating: false,
            rewinds: 0,
            deleting: false,
            loading: HashMap::new(),
            joined: HashMap::new(),
        }),
        cache: RefCell::new(cache),
        metrics,
        recovery,
        watches: RefCell::new(Some(watches)),
        hooks: Rc::new(HookQueue::new(hooks)),
        hook_task: RefCell::new(None),
        head: Rc::new(Signal::new()),
        work: Rc::new(Signal::new()),
        task: RefCell::new(None),
        trimmer: RefCell::new(None),
        trimmer_wake: Rc::new(Signal::new()),
        trimmer_stop: Cell::new(false),
    });
    shared.files_changed();
    // The first hook: what recovery found.
    shared.hooks.push(HookEvent::Recover(shared.recovery));
    if shared.hooks.has_hooks() {
        let task = compio::runtime::spawn(HookQueue::run(shared.hooks.clone()));
        *shared.hook_task.borrow_mut() = Some(task);
    }
    let writer = Writer::new(&shared, segment, resume, tail_chunk);
    let task = compio::runtime::spawn(supervise(writer));
    *shared.task.borrow_mut() = Some(task);
    let applied = shared
        .watches
        .borrow()
        .as_ref()
        .and_then(|watches| watches.applied.as_ref().map(|held| held.watch().clone()));
    if let Some(applied) = applied {
        crate::write::start_trimmer(&shared, applied);
    }
    shared.metrics.recovery_duration.finish(started);
    Ok(Log::new(shared))
}

/// Moves a log whose last segment is V1 to V2: seals that segment (writes
/// its index; one with no entry is removed) and starts a V2 segment at the
/// head. The V1 segments stay readable until trimmed.
async fn migrate(
    dir: &std::path::Path,
    tail: Recovered,
    segments: &mut BTreeMap<u64, SegmentInfo>,
    options: &Options,
    direct: bool,
    metrics: &LogMetrics,
) -> Result<Recovered, Error> {
    let head = tail.head();
    let base = tail.segment.base_offset();
    let Recovered {
        mut segment,
        mut info,
        last_offset,
        resume,
        ..
    } = tail;
    segment.seal();
    if last_offset.is_some() {
        write_index_file(
            &v1_index_path(dir, base),
            v1::encode_index(&resume.positions),
        )
        .await?;
        info.active = false;
        segments.insert(base, info);
        drop(segment);
        return recover_v2(dir, head, None, options, direct, metrics).await;
    }
    // The V2 segment is made, its name durable, before the empty V1 one
    // goes: a crash in between leaves both at the same base, and the next
    // open removes the V1 one. The other way round, a crash could leave no
    // segment at all, and the log would forget its head.
    let v2 = recover_v2(dir, head, None, options, direct, metrics).await?;
    // Its reader shares the file; dropping both closes it.
    drop(info);
    drop(segment);
    remove_empty_v1(dir, base).await?;
    Ok(v2)
}

/// Finishes a reset a crash cut short: the segment it made at `base`, in
/// `format`, at `path`, holds no entry and replaces every other segment.
/// They go, newest first, and it takes its name.
async fn finish_reset(
    dir: &std::path::Path,
    listing: &mut Listing,
    base: u64,
    format: Format,
    path: &std::path::Path,
) -> Result<(), Error> {
    listing.v2.sort_unstable();
    listing.v1.sort_unstable();
    listing.v0.sort_unstable();
    for old in listing.v2.drain(..).rev() {
        compio::fs::remove_file(Format::V2.segment_path(dir, old)).await?;
    }
    for old in listing.v1.drain(..).rev() {
        remove_file_if_exists(&v1_index_path(dir, old)).await?;
        compio::fs::remove_file(Format::V1.segment_path(dir, old)).await?;
    }
    for old in listing.v0.drain(..).rev() {
        remove_file_if_exists(&v0_index_path(dir, old)).await?;
        compio::fs::remove_file(v0_segment_path(dir, old)).await?;
    }
    compio::fs::rename(path, format.segment_path(dir, base)).await?;
    sync_dir(dir).await?;
    match format {
        Format::V1 => listing.v1.push(base),
        Format::V2 => listing.v2.push(base),
    }
    Ok(())
}

/// Removes the V1 segment at `base`, which holds no entry, and its index,
/// durably.
async fn remove_empty_v1(dir: &std::path::Path, base: u64) -> Result<(), Error> {
    remove_file_if_exists(&v1_index_path(dir, base)).await?;
    compio::fs::remove_file(Format::V1.segment_path(dir, base)).await?;
    sync_dir(dir).await?;
    Ok(())
}

/// Removes the segment of the format before V1 at `base`, which holds no
/// entry or is replaced, and its index, durably.
async fn remove_v0(dir: &std::path::Path, base: u64) -> Result<(), Error> {
    remove_file_if_exists(&v0_index_path(dir, base)).await?;
    compio::fs::remove_file(v0_segment_path(dir, base)).await?;
    sync_dir(dir).await?;
    Ok(())
}

/// Creates the segment the log writes next, at `base`, in its format.
async fn create_tail(
    dir: &std::path::Path,
    base: u64,
    seed: u32,
    options: &Options,
    direct: bool,
    metrics: &LogMetrics,
) -> Result<Recovered, Error> {
    match options.format {
        Format::V1 => recover_v1(dir, base, seed, None, options, direct, metrics).await,
        Format::V2 => recover_v2(dir, base, None, options, direct, metrics).await,
    }
}

/// The last segment is of the format before V1: the one the Go WAL was
/// writing. fanwal never writes that format, so it seals it, rebuilding its
/// index from the segment (one left next to it may be stale, as the Go WAL
/// has it), and starts a segment in the log's format at the head. The V1
/// chain starts from 0 there, as the Go WAL's does after a segment with no
/// CRC. One with no entry is replaced by the new segment at its base.
async fn seal_v0_tail(
    dir: &std::path::Path,
    base: u64,
    segments: &mut BTreeMap<u64, SegmentInfo>,
    options: &Options,
    direct: bool,
    metrics: &LogMetrics,
) -> Result<Recovered, Error> {
    remove_file_if_exists(&v0_index_path(dir, base)).await?;
    match load_sealed_v0(dir, base, options, direct, metrics).await {
        Ok(sealed) => {
            segments.insert(base, sealed.info);
            create_tail(dir, sealed.head, 0, options, direct, metrics).await
        }
        Err(SealedError::Empty) => {
            // The new segment is made, its name durable, before the empty
            // one goes: a crash in between leaves both at the same base,
            // and the next open removes the old one.
            let tail = create_tail(dir, base, 0, options, direct, metrics).await?;
            remove_v0(dir, base).await?;
            Ok(tail)
        }
        Err(SealedError::Failed(error)) => Err(error),
    }
}

#[cfg(test)]
#[path = "../tests/log/open.rs"]
mod tests;
