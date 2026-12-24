use std::cell::RefCell;
use std::io;
use std::rc::{Rc, Weak};

use fanwal_cache::{Chunk, ChunkKey};
use fanwal_segment::SegmentReader;

use crate::error::Error;
use crate::log::Format;
use crate::state::Shared;
use crate::state::Signal;

/// A chunk being read from disk. Every cursor that needs it waits on the
/// same load, as long as no truncate came between: a load keeps the
/// generation it started in, and one from an earlier generation is neither
/// joined nor cached, since it may hold bytes a truncate cut.
pub(crate) struct LoadSlot {
    pub(crate) key: ChunkKey,
    generation: u64,
    result: RefCell<Option<Result<Rc<Chunk>, LoadError>>>,
    pub(crate) signal: Signal,
}

#[derive(Clone, Debug)]
enum LoadError {
    Gone,
    Io(io::ErrorKind, String),
}

impl LoadSlot {
    /// The result, once the load has finished.
    pub(crate) fn result(&self) -> Option<Result<Rc<Chunk>, Error>> {
        let result = self.result.borrow();
        let result = result.as_ref()?;
        Some(match result {
            Ok(chunk) => Ok(chunk.clone()),
            Err(LoadError::Gone) => Err(Error::Closed),
            Err(LoadError::Io(kind, message)) => {
                Err(Error::Io(io::Error::new(*kind, message.clone())))
            }
        })
    }
}

/// Starts loading the chunk with `key`, or joins the load in progress.
pub(crate) fn start_load(shared: &Rc<Shared>, key: ChunkKey) -> Rc<LoadSlot> {
    let mut state = shared.state.borrow_mut();
    if let Some(slot) = state.loading.get(&key)
        && slot.generation == state.generation
    {
        return slot.clone();
    }
    let slot = Rc::new(LoadSlot {
        key,
        generation: state.generation,
        result: RefCell::new(None),
        signal: Signal::new(),
    });
    state.loading.insert(key, slot.clone());
    drop(state);
    compio::runtime::spawn(load(Rc::downgrade(shared), slot.clone())).detach();
    slot
}

/// Starts loading the chunk with `key` ahead of the cursors, unless it is
/// cached, already loading, or the cache has no room for it.
pub(crate) fn prefetch(shared: &Rc<Shared>, key: ChunkKey) {
    let chunk_len = shared.options.chunk_len(key.index());
    {
        let state = shared.state.borrow();
        let Some(info) = state.segments.get(&key.segment()) else {
            return;
        };
        let start = key.index() * shared.options.chunk_size_u64();
        let end = if info.active {
            info.written
        } else {
            shared.options.segment_size
        };
        let loading = state
            .loading
            .get(&key)
            .is_some_and(|slot| slot.generation == state.generation);
        if start >= end || loading {
            return;
        }
        let cache = shared.cache.borrow();
        if cache.get(key).is_some() || !cache.has_room(chunk_len) {
            return;
        }
    }
    shared.metrics.prefetched();
    start_load(shared, key);
}

async fn load(shared: Weak<Shared>, slot: Rc<LoadSlot>) {
    let result = read_chunk(&shared, slot.key, slot.generation).await;
    if let Some(shared) = shared.upgrade() {
        let mut state = shared.state.borrow_mut();
        // A load from after a truncate may have taken this one's place.
        if state
            .loading
            .get(&slot.key)
            .is_some_and(|current| Rc::ptr_eq(current, &slot))
        {
            state.loading.remove(&slot.key);
        }
    }
    *slot.result.borrow_mut() = Some(result);
    slot.signal.notify();
}

async fn read_chunk(
    shared: &Weak<Shared>,
    key: ChunkKey,
    generation: u64,
) -> Result<Rc<Chunk>, LoadError> {
    let io_error = |error: Error| match error {
        Error::Io(error) => LoadError::Io(error.kind(), error.to_string()),
        other => LoadError::Io(io::ErrorKind::Other, other.to_string()),
    };
    let (reader, written, path, direct, chunk_size, chunk_len, segment_size, format, file_len) = {
        let shared = shared.upgrade().ok_or(LoadError::Gone)?;
        let state = shared.state.borrow();
        let info = state.segments.get(&key.segment()).ok_or(LoadError::Gone)?;
        (
            info.reader.clone(),
            info.active.then_some(info.written),
            info.segment_path(&shared.dir, key.segment()),
            shared.direct,
            shared.options.chunk_size,
            shared.options.chunk_len(key.index()),
            shared.options.segment_size,
            info.format,
            info.file_len,
        )
    };
    let reader = match reader {
        Some(reader) => reader,
        None => {
            let reader = SegmentReader::open(&path, direct)
                .await
                .map_err(|error| io_error(error.into()))?;
            let shared = shared.upgrade().ok_or(LoadError::Gone)?;
            let mut state = shared.state.borrow_mut();
            // The file opened may be one a truncate since replaced.
            if !state.truncating
                && state.generation == generation
                && let Some(info) = state.segments.get_mut(&key.segment())
            {
                info.reader.get_or_insert_with(|| reader.clone());
            }
            reader
        }
    };
    let start = key.index() * chunk_size as u64;
    let read = match format {
        // What the file holds of the chunk: a V1 file is a byte longer
        // than its segment, and a sealed one may be shorter.
        Format::V1 => reader.read_available(start, chunk_size).await,
        Format::V2 => {
            // The segment being written is at least `segment_size` long; a
            // sealed one is as long as its file, from whichever size it was
            // written with.
            let len = if let Some(written) = written {
                if written > segment_size {
                    // A file written with a larger segment size: what it
                    // holds of the chunk; the bytes past `written` go below.
                    chunk_size
                } else {
                    chunk_len
                }
            } else {
                let file_len = match file_len {
                    Some(file_len) => file_len,
                    None => sealed_len(shared, key.segment(), generation, &reader)
                        .await
                        .map_err(|error| io_error(error.into()))?,
                };
                usize::try_from(file_len.saturating_sub(start))
                    .map_or(chunk_size, |left| left.min(chunk_size))
            };
            if len == 0 {
                return Err(LoadError::Io(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "chunk {} is past the end of segment {}",
                        key.index(),
                        key.segment()
                    ),
                ));
            }
            if written.is_some_and(|written| written > segment_size) {
                reader.read_available(start, len).await
            } else {
                reader.read(start, len).await
            }
        }
    };
    let mut bytes = read.map_err(|error| io_error(error.into()))?;
    let read = bytes.len() as u64;
    // In the segment being written, keep only what was durable before the
    // read: the bytes after it may still change.
    if let Some(written) = written {
        let valid = usize::try_from(written.saturating_sub(start)).unwrap_or(usize::MAX);
        // No more than `written`, which is at most the chunk's length.
        bytes.truncate(valid.min(chunk_size));
    }
    let chunk = Rc::new(Chunk::from_vec(key, bytes));
    let shared = shared.upgrade().ok_or(LoadError::Gone)?;
    shared.metrics.disk_read(1, read);
    {
        // A truncate that started since the load did may have cut what it
        // read, and written new entries where the cut ones were.
        let state = shared.state.borrow();
        if state.truncating
            || state.generation != generation
            || !state.segments.contains_key(&key.segment())
        {
            return Ok(chunk);
        }
    }
    let chunk = shared.cache.borrow_mut().insert(chunk, crate::state::now());
    Ok(chunk)
}

/// The file length of the sealed segment with `base`, read once and kept.
async fn sealed_len(
    shared: &Weak<Shared>,
    base: u64,
    generation: u64,
    reader: &SegmentReader,
) -> Result<u64, fanwal_segment::SegmentError> {
    let file_len = reader.file_len().await?;
    if let Some(shared) = shared.upgrade() {
        let mut state = shared.state.borrow_mut();
        // Kept only for the file the log still has: a truncate may have
        // replaced it meanwhile.
        if !state.truncating
            && state.generation == generation
            && let Some(info) = state.segments.get_mut(&base)
            && !info.active
        {
            info.file_len = Some(file_len);
        }
    }
    Ok(file_len)
}

#[cfg(test)]
#[path = "../tests/read/load.rs"]
mod tests;
