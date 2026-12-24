use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use fanwal_cache::{Chunk, ChunkKey, CursorSlot};
use fanwal_codec::v0;
use fanwal_codec::v1;
use fanwal_codec::{
    End, Fragment, FragmentKind, HEADER_SIZE, RecordAssembler, Step, chain_seed, decode_batch,
    log_number, next_fragment, next_fragment_unchecked,
};

use crate::error::Error;
use crate::log::Format;
use crate::read::{Entry, EntryMeta};
use crate::read::{LoadSlot, prefetch, start_load};
use crate::state::{IndexPoint, Joined, Pending, Shared, Status, Storage};

/// How many entries a cursor returns in a row before it yields, so a cursor
/// with a long backlog doesn't hold the thread.
const BUDGET: u32 = 128;

/// The most V1 records a cursor decodes at once.
const V1_RUN: usize = 256;

/// How many shared joined records the log tracks before it forgets those no
/// cursor holds any more.
const JOINED_PRUNE: usize = 64;

/// The fragment at `in_chunk` in `chunk`, where `bytes` starts. Its CRC is
/// checked only if no reader checked it before, nor the writer wrote it.
fn fragment_at<'a>(chunk: &Chunk, in_chunk: usize, bytes: &'a [u8], place: Place) -> Step<'a> {
    let log = log_number(place.segment);
    let verified = chunk.verified();
    if in_chunk < verified
        && let Step::Fragment(fragment) = next_fragment_unchecked(bytes, place.position, log)
        && in_chunk + fragment.size <= verified
    {
        return Step::Fragment(fragment);
    }
    let step = next_fragment(bytes, place.position, place.crc, log);
    match step {
        Step::Fragment(Fragment { size, .. }) | Step::Padding(size) => {
            chunk.mark_verified(in_chunk, in_chunk + size);
        }
        Step::End(_) => {}
    }
    step
}

/// The V1 record at `in_chunk` in `chunk`, where `bytes` starts, checked
/// like [`fragment_at`]; with `v0`, the V0 record there, which has no CRC.
fn v1_record_at<'a>(chunk: &Chunk, in_chunk: usize, bytes: &'a [u8], v0: bool) -> v1::Step<'a> {
    if v0 {
        return v0::next_record(bytes);
    }
    let verified = chunk.verified();
    if in_chunk < verified
        && let v1::Step::Record(record) = v1::next_record_unchecked(bytes)
        && in_chunk + record.size <= verified
    {
        return v1::Step::Record(record);
    }
    let step = v1::next_record(bytes);
    if let v1::Step::Record(record) = step {
        chunk.mark_verified(in_chunk, in_chunk + record.size);
    }
    step
}

/// The record at the start of `bytes`: a V0 one with `v0`, else a V1 one.
fn parse_record(bytes: &[u8], v0: bool) -> v1::Step<'_> {
    if v0 {
        v0::next_record(bytes)
    } else {
        v1::next_record(bytes)
    }
}

/// A position in the log that reads forward. `!Send`; dropping it releases
/// its memory.
///
/// [`next`](Cursor::next) returns one entry at a time and waits at the head.
/// The cursor is also a [`Stream`](futures_core::Stream) of entries.
///
/// A cursor also keeps a cumulative ack and can [`rewind`](Cursor::rewind)
/// to just after it: see [Replication](#replication).
///
/// # Replication
///
/// A replication leader keeps one cursor per follower, streams what
/// [`next`](Cursor::next) returns to it, and passes each offset the
/// follower made durable to [`ack`](Cursor::ack). The read position moves
/// back in two cases:
///
/// - **The stream breaks** (a network error, or the follower restarts and
///   loses what it hadn't made durable): [`rewind`](Cursor::rewind), and
///   send again from the entry after the last ack.
/// - **The follower installs a snapshot**, after `next` failed with
///   [`Error::Trimmed`]: `ack(snapshot_offset)`, then `rewind`, and stream
///   on from the entry after the snapshot.
///
/// ```no_run
/// # async fn follower(log: fanwal::Log) -> Result<(), fanwal::Error> {
/// # let send = |_: &[u8]| -> Result<(), ()> { Ok(()) };
/// # let durable_on_follower = || -> Option<u64> { None };
/// # let install_snapshot = || -> u64 { 0 };
/// let mut cursor = log.cursor(log.first_offset())?;
/// loop {
///     if let Some(durable) = durable_on_follower() {
///         cursor.ack(durable);
///     }
///     match cursor.next().await {
///         Ok(Some(entry)) => {
///             if send(&entry).is_err() {
///                 // The stream broke: send again after the last ack.
///                 cursor.rewind();
///             }
///         }
///         Ok(None) => return Ok(()),
///         Err(fanwal::Error::Trimmed { .. }) => {
///             // The follower fell behind the trimmed log: a snapshot.
///             let snapshot = install_snapshot();
///             cursor.ack(snapshot);
///             cursor.rewind();
///         }
///         Err(error) => return Err(error),
///     }
/// }
/// # }
/// ```
///
/// Acks never hold back trimming nor keep chunks in memory: trimming
/// follows the [applied watch](crate::LogBuilder::commit_watch) alone, and a
/// follower that falls behind it gets [`Error::Trimmed`].
pub struct Cursor {
    shared: Rc<Shared>,
    /// The offset the cursor was opened at: where a rewind goes before the
    /// first ack.
    start: u64,
    acked: Option<u64>,
    next_offset: u64,
    place: Option<Place>,
    slot: Rc<CursorSlot<Pending>>,
    generation: u64,
    assembler: RecordAssembler,
    record_start: Option<IndexPoint>,
    /// A V1 record being copied together across chunks.
    joining: Option<Joining>,
    waiting: Option<Rc<LoadSlot>>,
    budget: u32,
}

/// A V1 record that runs past its chunk, copied as the chunks come.
struct Joining {
    start: IndexPoint,
    /// A V0 record.
    v0: bool,
    /// The record's size, header included.
    size: usize,
    bytes: Vec<u8>,
}

/// Where the next fragment is.
#[derive(Clone, Copy, Debug)]
struct Place {
    segment: u64,
    position: u64,
    crc: u32,
    /// The offset of the record there; V1 only.
    offset: u64,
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
            start: from,
            acked: None,
            next_offset: from,
            place: None,
            slot,
            generation,
            assembler: RecordAssembler::new(),
            record_start: None,
            joining: None,
            waiting: None,
            budget: 0,
        }
    }

    /// The offset `next` will return.
    #[must_use]
    pub fn offset(&self) -> u64 {
        self.next_offset
    }

    /// Acks every entry up to and including `offset`. Acks are cumulative
    /// and only move forward: an ack at or below the last one does nothing.
    ///
    /// An ack is only a mark for [`rewind`](Cursor::rewind): it doesn't move
    /// the read position, hold back trimming, or keep anything in memory.
    /// It may be past what the cursor has read (the offset of a snapshot
    /// the follower installed) or before the offset the cursor was opened
    /// at (a follower that has less than the leader assumed): the next
    /// rewind goes to just after it either way.
    pub fn ack(&mut self, offset: u64) {
        if self.acked.is_none_or(|acked| offset > acked) {
            self.acked = Some(offset);
        }
    }

    /// The last ack, `None` before the first.
    #[must_use]
    pub fn acked(&self) -> Option<u64> {
        self.acked
    }

    /// Moves the read position to just after the last ack, or to the offset
    /// the cursor was opened at if nothing was acked: that is the offset
    /// the next [`next`](Cursor::next) returns. The cursor drops the chunk
    /// and decoded record it holds, and any load it waits for, and finds
    /// its place again from the log's index, so nothing it read before is
    /// returned again from memory.
    ///
    /// `next` then behaves as on a new cursor
    /// ([`Log::cursor`](crate::Log::cursor)) at that offset, except that
    /// `next` returns the errors that opening would:
    ///
    /// - below the log's first offset, [`Error::Trimmed`];
    /// - at the head, it waits for appends;
    /// - past the head (an ack past the head, or a truncate that dropped
    ///   acked entries), [`Error::OutOfRange`], until the head passes it.
    ///
    /// These errors leave the cursor where it is, so it can be acked and
    /// rewound again. A rewind works the same on a cursor that already
    /// returned an error, on one read as a [`Stream`](futures_core::Stream)
    /// (between two polls), and on one whose refs
    /// [`cursor_ttl`](crate::LogBuilder::cursor_ttl) released. During a
    /// [`truncate`](crate::Log::truncate), `next` waits for it to finish, as
    /// always, and then reads what is in the log after it.
    pub fn rewind(&mut self) {
        self.next_offset = self
            .acked
            .map_or(self.start, |acked| acked.saturating_add(1));
        self.budget = 0;
        self.forget_position();
    }

    /// The next entry, waiting at the head. `Ok(None)` once the log is
    /// closed.
    ///
    /// # Errors
    ///
    /// - [`Error::Trimmed`]: the cursor's offset was trimmed.
    /// - [`Error::OutOfRange`]: a truncate moved the head below it.
    /// - [`Error::Failed`]: at the head of a log that stopped for good.
    /// - [`Error::Corrupt`], [`Error::Io`]: reading failed.
    pub async fn next(&mut self) -> Result<Option<Entry>, Error> {
        poll_fn(|cx| self.poll_entry(cx)).await
    }

    fn poll_entry(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Entry>, Error>> {
        self.slot.mark_active();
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
                        return Poll::Ready(Err(state.failed()));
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
        self.joining = None;
        self.waiting = None;
    }

    /// The entry at `next_offset` from the decoded record, if it holds it.
    fn take_entry(&mut self) -> Option<Entry> {
        let entry = {
            let pending = self.slot.pending();
            let pending = pending.as_ref()?;
            let at = self
                .next_offset
                .checked_sub(pending.first_offset)
                .and_then(|at| usize::try_from(at).ok());
            at.and_then(|at| {
                let range = pending.entries.get(at)?;
                Some(Entry::new(
                    EntryMeta::new(self.next_offset, pending.checksums.get(at).copied()),
                    pending.storage.clone(),
                    range.clone(),
                ))
            })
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
            .unwrap_or_else(|| info.start(*base));
        Ok(Place {
            segment: *base,
            position: point.position,
            crc: point.crc,
            offset: point.first_offset,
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
            let (written, format, v0) = {
                let state = self.shared.state.borrow();
                // Past its segment: on to the next one.
                if !self.assembler.is_partial()
                    && self.joining.is_none()
                    && let Some(next) = state.next_segment(place.segment)
                    && self.next_offset >= next
                {
                    self.place = Some(Place {
                        segment: next,
                        position: 0,
                        crc: chain_seed(log_number(next)),
                        offset: next,
                    });
                    self.slot.set_chunk(None);
                    continue;
                }
                match state.segments.get(&place.segment) {
                    Some(info) if info.damaged => {
                        return Poll::Ready(Err(Error::Corrupt {
                            segment: place.segment,
                            position: 0,
                        }));
                    }
                    Some(info) => (info.active.then_some(info.written), info.format, info.v0),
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
            if format == Format::V1 {
                match self.step_v1(place, &chunk, chunk_start, valid, written, v0) {
                    Some(result) => return Poll::Ready(result),
                    None => continue,
                }
            }
            let bytes = chunk.bytes().get(in_chunk..valid).unwrap_or_default();
            match fragment_at(&chunk, in_chunk, bytes, place) {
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
                        // Another cursor joined this record already: share it.
                        if fragment.kind == FragmentKind::First
                            && let Some((bytes, end, end_crc)) = self.joined(place)
                        {
                            place.position = end;
                            place.crc = end_crc;
                            self.place = Some(place);
                            let len = bytes.len();
                            return Poll::Ready(self.decode(
                                place.segment,
                                Storage::Owned(bytes),
                                0,
                                len,
                            ));
                        }
                    }
                    let complete =
                        if fragment.kind == FragmentKind::Full && !self.assembler.is_partial() {
                            let start = in_chunk + HEADER_SIZE;
                            Some((Storage::Chunk(chunk.clone()), start, fragment.payload.len()))
                        } else {
                            match self.assembler.push(fragment.kind, fragment.payload) {
                                Ok(true) => {
                                    let bytes = Rc::new(self.assembler.take());
                                    self.share_joined(
                                        place.segment,
                                        &bytes,
                                        place.position + fragment.size as u64,
                                        fragment.crc,
                                    );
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

    /// Reads the V1 record at `place` from `chunk`, whose valid bytes end at
    /// `valid`, into the slot. `None` to go on reading: the record continues
    /// in the next chunk, or the chunk was stale and is read again.
    fn step_v1(
        &mut self,
        mut place: Place,
        chunk: &Rc<Chunk>,
        chunk_start: u64,
        valid: usize,
        written: Option<u64>,
        v0: bool,
    ) -> Option<Result<(), Error>> {
        let chunk_size = self.shared.options.chunk_size;
        let in_chunk = usize::try_from(place.position - chunk_start).expect("inside a chunk");
        let bytes = chunk.bytes().get(in_chunk..valid).unwrap_or_default();
        let runs_to_chunk_end = valid == chunk_size;
        let corrupt = |position: u64| {
            Some(Err(Error::Corrupt {
                segment: place.segment,
                position,
            }))
        };
        if let Some(joining) = &mut self.joining {
            let take = (joining.size - joining.bytes.len()).min(bytes.len());
            joining.bytes.extend_from_slice(&bytes[..take]);
            place.position += take as u64;
            self.place = Some(place);
            if joining.bytes.len() < joining.size {
                if take == bytes.len() && runs_to_chunk_end {
                    return None;
                }
                return self.stale_chunk(&place, chunk, chunk_start, written);
            }
            if let v1::Step::Continues(size) = parse_record(&joining.bytes, joining.v0)
                && size > joining.size
            {
                // The header was what crossed; now its size is known.
                joining.size = size;
                return None;
            }
            let joining = self.joining.take().expect("a record being joined");
            let (previous, crc, header, len) = match parse_record(&joining.bytes, joining.v0) {
                v1::Step::Record(record) => (
                    record.previous,
                    record.crc,
                    record.size - record.payload.len(),
                    record.payload.len(),
                ),
                _ => return corrupt(joining.start.position),
            };
            place.offset += 1;
            self.place = Some(place);
            let storage = Storage::Owned(Rc::new(joining.bytes));
            let mut start = joining.start;
            start.crc = previous;
            let crc = (!joining.v0).then_some(crc);
            self.set_v1_record(place.segment, start, storage, header, len, crc);
            return Some(Ok(()));
        }
        match v1_record_at(chunk, in_chunk, bytes, v0) {
            v1::Step::Record(mut record) => {
                // Takes the run of whole records here at once, rather than
                // one record per call.
                let first_offset = place.offset;
                let mut entries = Vec::new();
                let mut checksums = Vec::new();
                let mut at = in_chunk;
                let mut state = self.shared.state.borrow_mut();
                let mut info = state.segments.get_mut(&place.segment);
                loop {
                    if let Some(info) = info.as_mut() {
                        info.add_point(IndexPoint {
                            first_offset: place.offset,
                            position: place.position,
                            crc: record.previous,
                        });
                    }
                    let from = at + record.size - record.payload.len();
                    entries.push(from..from + record.payload.len());
                    if !v0 {
                        checksums.push((record.previous, record.crc));
                    }
                    place.position += record.size as u64;
                    place.offset += 1;
                    at += record.size;
                    if entries.len() == V1_RUN {
                        break;
                    }
                    match v1_record_at(chunk, at, &bytes[at - in_chunk..], v0) {
                        v1::Step::Record(next) => record = next,
                        // The next call reads on from here.
                        _ => break,
                    }
                }
                drop(state);
                self.place = Some(place);
                self.slot.set_pending(Some(Pending {
                    first_offset,
                    entries,
                    storage: Storage::Chunk(chunk.clone()),
                    checksums,
                }));
                Some(Ok(()))
            }
            v1::Step::Continues(size) if runs_to_chunk_end => {
                // The header can be cut too; its previous CRC is read once
                // the record is whole.
                self.joining = Some(Joining {
                    v0,
                    start: IndexPoint {
                        first_offset: place.offset,
                        position: place.position,
                        crc: 0,
                    },
                    size,
                    bytes: bytes.to_vec(),
                });
                place.position += bytes.len() as u64;
                self.place = Some(place);
                None
            }
            v1::Step::Continues(_) => self.stale_chunk(&place, chunk, chunk_start, written),
            v1::Step::End | v1::Step::Corrupt => corrupt(place.position),
        }
    }

    /// Where a chunk ends before the record at `place` does: when the chunk
    /// was loaded before the writer wrote more of it, drops it so that the
    /// durable bytes are read again (`None`); otherwise the data is corrupt.
    fn stale_chunk(
        &mut self,
        place: &Place,
        chunk: &Rc<Chunk>,
        chunk_start: u64,
        written: Option<u64>,
    ) -> Option<Result<(), Error>> {
        let chunk_size = self.shared.options.chunk_size_u64();
        let key = chunk.key();
        if let Some(written) = written
            && place.position < written
            && (chunk.len() as u64) < (written - chunk_start).min(chunk_size)
        {
            let mut cache = self.shared.cache.borrow_mut();
            if cache
                .get(key)
                .is_some_and(|cached| Rc::ptr_eq(&cached, chunk))
            {
                cache.remove(key);
            }
            drop(cache);
            self.slot.set_chunk(None);
            return None;
        }
        Some(Err(Error::Corrupt {
            segment: place.segment,
            position: place.position,
        }))
    }

    /// Puts the V1 record that starts at `start` (whose `crc` is the previous
    /// record's, as stored) into the slot: its entry is `len` bytes from
    /// `from` in `storage`, and its CRC `crc` (`None` in V0, which has none).
    fn set_v1_record(
        &mut self,
        segment: u64,
        start: IndexPoint,
        storage: Storage,
        from: usize,
        len: usize,
        crc: Option<u32>,
    ) {
        if let Some(info) = self.shared.state.borrow_mut().segments.get_mut(&segment) {
            info.add_point(start);
        }
        let entry = from..from + len;
        self.slot.set_pending(Some(Pending {
            first_offset: start.first_offset,
            entries: vec![entry],
            storage,
            checksums: crc.map(|crc| (start.crc, crc)).into_iter().collect(),
        }));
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
            checksums: Vec::new(),
        }));
        Ok(())
    }

    /// The record starting at `place` if another cursor joined it from its
    /// fragments and still holds it: its bytes, and the position and CRC
    /// after its last fragment.
    fn joined(&self, place: Place) -> Option<(Rc<Vec<u8>>, u64, u32)> {
        let state = self.shared.state.borrow();
        let joined = state
            .joined
            .get(&(self.generation, place.segment, place.position))?;
        if joined.start_crc != place.crc {
            return None;
        }
        Some((joined.bytes.upgrade()?, joined.end, joined.end_crc))
    }

    /// Lets the cursors that reach the record this one just joined, which
    /// started at `record_start` and ends at `end`, share its bytes.
    fn share_joined(&self, segment: u64, bytes: &Rc<Vec<u8>>, end: u64, end_crc: u32) {
        let Some(start) = self.record_start else {
            return;
        };
        let mut state = self.shared.state.borrow_mut();
        if state.joined.len() >= JOINED_PRUNE {
            state
                .joined
                .retain(|_, joined| joined.bytes.strong_count() > 0);
        }
        state.joined.insert(
            (self.generation, segment, start.position),
            Joined {
                start_crc: start.crc,
                end,
                end_crc,
                bytes: Rc::downgrade(bytes),
            },
        );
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

#[cfg(test)]
#[path = "../tests/read/cursor.rs"]
mod tests;
