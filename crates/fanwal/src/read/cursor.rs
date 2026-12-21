use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Instant;

use fanwal_cache::{Chunk, ChunkKey, CursorSlot};
use fanwal_codec::{
    End, FragmentKind, HEADER_SIZE, RecordAssembler, Step, chain_seed, decode_batch, log_number,
    next_fragment,
};

use crate::error::Error;
use crate::read::Entry;
use crate::read::{LoadSlot, prefetch, start_load};
use crate::state::{IndexPoint, Pending, Shared, Status, Storage};

/// How many entries a cursor returns in a row before it yields, so a cursor
/// with a long backlog doesn't hold the thread.
const BUDGET: u32 = 128;

/// A position in the log that reads forward. `!Send`; dropping it releases
/// its memory.
///
/// [`next`](Cursor::next) returns one entry at a time and waits at the head.
/// The cursor is also a [`Stream`](futures_core::Stream) of entries.
pub struct Cursor {
    shared: Rc<Shared>,
    next_offset: u64,
    place: Option<Place>,
    slot: Rc<CursorSlot<Pending>>,
    generation: u64,
    assembler: RecordAssembler,
    record_start: Option<IndexPoint>,
    waiting: Option<Rc<LoadSlot>>,
    budget: u32,
}

/// Where the next fragment is.
#[derive(Clone, Copy, Debug)]
struct Place {
    segment: u64,
    position: u64,
    crc: u32,
}

impl Cursor {
    pub(crate) fn new(
        shared: Rc<Shared>,
        from: u64,
        slot: Rc<CursorSlot<Pending>>,
        generation: u64,
    ) -> Cursor {
        Cursor {
            shared,
            next_offset: from,
            place: None,
            slot,
            generation,
            assembler: RecordAssembler::new(),
            record_start: None,
            waiting: None,
            budget: 0,
        }
    }

    /// The offset `next` will return.
    #[must_use]
    pub fn offset(&self) -> u64 {
        self.next_offset
    }

    /// The next entry, waiting at the head. `Ok(None)` once the log is
    /// closed.
    ///
    /// # Errors
    ///
    /// - [`Error::Trimmed`]: the cursor's offset was trimmed.
    /// - [`Error::OutOfRange`]: a truncate moved the head below it.
    /// - [`Error::Failed`]: at the head of a log whose write failed.
    /// - [`Error::Corrupt`], [`Error::Io`]: reading failed.
    pub async fn next(&mut self) -> Result<Option<Entry>, Error> {
        poll_fn(|cx| self.poll_entry(cx)).await
    }

    fn poll_entry(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Entry>, Error>> {
        self.slot.touch(Instant::now());
        loop {
            {
                let shared = self.shared.clone();
                let state = shared.state.borrow();
                if state.status == Status::Closed {
                    return Poll::Ready(Ok(None));
                }
                if state.truncating {
                    self.shared.head.register(cx.waker());
                    return Poll::Pending;
                }
                if state.generation != self.generation || self.slot.take_released() {
                    self.generation = state.generation;
                    self.forget_position();
                }
                if self.next_offset < state.first_offset {
                    return Poll::Ready(Err(Error::Trimmed {
                        first: state.first_offset,
                    }));
                }
                if self.next_offset > state.head {
                    return Poll::Ready(Err(Error::OutOfRange { head: state.head }));
                }
                if self.next_offset < state.head {
                    if self.budget >= BUDGET {
                        self.budget = 0;
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    if let Some(entry) = self.take_entry() {
                        self.budget += 1;
                        let lag = state.head - entry.offset() - 1;
                        self.shared.metrics.cursor_read(entry.len(), lag);
                        return Poll::Ready(Ok(Some(entry)));
                    }
                } else {
                    self.budget = 0;
                    if state.status == Status::Failed {
                        return Poll::Ready(Err(Error::Failed));
                    }
                    self.shared.head.register(cx.waker());
                    return Poll::Pending;
                }
            }
            match self.read_record(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => {
                    self.budget = 0;
                    return Poll::Pending;
                }
            }
        }
    }

    /// Drops what the cursor knows about where it is; it finds its offset
    /// again from the index.
    fn forget_position(&mut self) {
        self.place = None;
        self.slot.set_pending(None);
        self.slot.set_chunk(None);
        self.assembler.clear();
        self.record_start = None;
        self.waiting = None;
    }

    /// The entry at `next_offset` from the decoded record, if it holds it.
    fn take_entry(&mut self) -> Option<Entry> {
        let entry = {
            let pending = self.slot.pending();
            let pending = pending.as_ref()?;
            let at = self.next_offset.checked_sub(pending.first_offset);
            let range = at
                .and_then(|at| usize::try_from(at).ok())
                .and_then(|at| pending.entries.get(at));
            range.map(|range| Entry::new(self.next_offset, pending.storage.clone(), range.clone()))
        };
        match entry {
            Some(entry) => {
                self.next_offset += 1;
                Some(entry)
            }
            None => {
                self.slot.set_pending(None);
                None
            }
        }
    }

    /// Where reading for `next_offset` starts: the last index point at or
    /// before it, or the start of its segment.
    fn locate(&self) -> Result<Place, Error> {
        let state = self.shared.state.borrow();
        let (base, info) = state
            .segments
            .range(..=self.next_offset)
            .next_back()
            .ok_or(Error::Trimmed {
                first: state.first_offset,
            })?;
        let point = info
            .point_for(self.next_offset)
            .unwrap_or_else(|| IndexPoint::start(*base));
        Ok(Place {
            segment: *base,
            position: point.position,
            crc: point.crc,
        })
    }

    /// Reads fragments until a record is decoded into the slot.
    fn read_record(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        let chunk_size = self.shared.options.chunk_size as u64;
        loop {
            let mut place = match self.place {
                Some(place) => place,
                None => {
                    let place = match self.locate() {
                        Ok(place) => place,
                        Err(error) => return Poll::Ready(Err(error)),
                    };
                    self.place = Some(place);
                    place
                }
            };
            let written = {
                let state = self.shared.state.borrow();
                // Past its segment: on to the next one.
                if !self.assembler.is_partial()
                    && let Some(next) = state.next_segment(place.segment)
                    && self.next_offset >= next
                {
                    self.place = Some(Place {
                        segment: next,
                        position: 0,
                        crc: chain_seed(log_number(next)),
                    });
                    self.slot.set_chunk(None);
                    continue;
                }
                match state.segments.get(&place.segment) {
                    Some(info) => info.active.then_some(info.written),
                    None => {
                        // Its segment was trimmed or truncated away.
                        drop(state);
                        self.forget_position();
                        continue;
                    }
                }
            };

            let key = ChunkKey::new(place.segment, place.position / chunk_size);
            let chunk = match self.slot.chunk() {
                Some(chunk) if chunk.key() == key => chunk,
                _ => match self.chunk(key, cx) {
                    Poll::Ready(Ok(chunk)) => {
                        self.slot.set_chunk(Some(chunk.clone()));
                        chunk
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Pending => return Poll::Pending,
                },
            };
            let chunk_start = key.index() * chunk_size;
            let in_chunk = usize::try_from(place.position - chunk_start).expect("inside a chunk");
            let mut valid = chunk.len();
            if let Some(written) = written {
                let durable =
                    usize::try_from(written.saturating_sub(chunk_start)).unwrap_or(usize::MAX);
                valid = valid.min(durable);
            }
            let bytes = chunk.bytes().get(in_chunk..valid).unwrap_or_default();
            match next_fragment(bytes, place.position, place.crc, log_number(place.segment)) {
                Step::Padding(skip) => {
                    place.position += skip as u64;
                    self.place = Some(place);
                }
                Step::Fragment(fragment) => {
                    if !self.assembler.is_partial() {
                        self.record_start = Some(IndexPoint {
                            first_offset: 0,
                            position: place.position,
                            crc: place.crc,
                        });
                    }
                    let complete =
                        if fragment.kind == FragmentKind::Full && !self.assembler.is_partial() {
                            let start = in_chunk + HEADER_SIZE;
                            Some((Storage::Chunk(chunk.clone()), start, fragment.payload.len()))
                        } else {
                            match self.assembler.push(fragment.kind, fragment.payload) {
                                Ok(true) => {
                                    let bytes: Rc<[u8]> = Rc::from(self.assembler.take());
                                    let len = bytes.len();
                                    Some((Storage::Owned(bytes), 0, len))
                                }
                                Ok(false) => None,
                                Err(_) => {
                                    return Poll::Ready(Err(Error::Corrupt {
                                        segment: place.segment,
                                        position: place.position,
                                    }));
                                }
                            }
                        };
                    place.position += fragment.size as u64;
                    place.crc = fragment.crc;
                    self.place = Some(place);
                    if let Some((storage, start, len)) = complete {
                        return Poll::Ready(self.decode(place.segment, storage, start, len));
                    }
                }
                Step::End(end) => {
                    // A chunk loaded before the writer wrote more of it: drop
                    // it and read the durable bytes again.
                    if end == End::Incomplete
                        && let Some(written) = written
                        && place.position < written
                        && (chunk.len() as u64) < (written - chunk_start).min(chunk_size)
                    {
                        let mut cache = self.shared.cache.borrow_mut();
                        if cache
                            .get(key)
                            .is_some_and(|cached| Rc::ptr_eq(&cached, &chunk))
                        {
                            cache.remove(key);
                        }
                        drop(cache);
                        self.slot.set_chunk(None);
                        continue;
                    }
                    return Poll::Ready(Err(Error::Corrupt {
                        segment: place.segment,
                        position: place.position,
                    }));
                }
            }
        }
    }

    /// Decodes the record whose payload is `len` bytes at `start` in
    /// `storage`, into the slot.
    fn decode(
        &mut self,
        segment: u64,
        storage: Storage,
        start: usize,
        len: usize,
    ) -> Result<(), Error> {
        let record_start = self.record_start.take();
        let corrupt = || Error::Corrupt {
            segment,
            position: record_start.map_or(0, |point| point.position),
        };
        let payload = &storage.bytes()[start..start + len];
        let batch = decode_batch(payload).map_err(|_| corrupt())?;
        if let Some(mut point) = record_start {
            point.first_offset = batch.first_offset;
            let mut state = self.shared.state.borrow_mut();
            if let Some(info) = state.segments.get_mut(&segment) {
                info.add_point(point);
            }
        }
        let entries = batch
            .entries
            .into_iter()
            .map(|range| range.start + start..range.end + start)
            .collect();
        self.slot.set_pending(Some(Pending {
            first_offset: batch.first_offset,
            entries,
            storage,
        }));
        Ok(())
    }

    /// The chunk with `key`: from the cache, or loaded from disk, with the
    /// next ones prefetched.
    fn chunk(&mut self, key: ChunkKey, cx: &mut Context<'_>) -> Poll<Result<Rc<Chunk>, Error>> {
        if let Some(chunk) = self.shared.cache.borrow().get(key) {
            if self.waiting.take().is_none_or(|waiting| waiting.key != key) {
                self.shared.metrics.cache_hit();
            }
            return Poll::Ready(Ok(chunk));
        }
        if let Some(waiting) = &self.waiting
            && waiting.key == key
        {
            if let Some(result) = waiting.result() {
                self.waiting = None;
                return Poll::Ready(result);
            }
            waiting.signal.register(cx.waker());
            return Poll::Pending;
        }
        self.shared.metrics.cache_miss();
        let load = start_load(&self.shared, key);
        load.signal.register(cx.waker());
        self.waiting = Some(load);
        for ahead in 1..=self.shared.options.prefetch as u64 {
            prefetch(
                &self.shared,
                ChunkKey::new(key.segment(), key.index() + ahead),
            );
        }
        Poll::Pending
    }
}

impl futures_core::Stream for Cursor {
    type Item = Result<Entry, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_entry(cx).map(Result::transpose)
    }
}

impl Drop for Cursor {
    fn drop(&mut self) {
        self.shared.metrics.cursor_dropped();
    }
}

impl fmt::Debug for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cursor")
            .field("offset", &self.next_offset)
            .finish()
    }
}
