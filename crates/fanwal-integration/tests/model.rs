//! A long random sequence of operations on one log, checked step by step
//! against a simple model: a first offset, a head, and the bytes of every
//! entry between them. Appends (some at a wrong offset, refused), reads,
//! cursors and entries held across steps (acked and rewound, too), trims
//! (by hand and automatic, from a commit offset), truncates, resets in place,
//! deleting the log and making it again at an offset, and closing and
//! reopening, in V1, V2, or V1 then V2.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use fanwal::{CommitWatch, Cursor, Entry, Error, Format, Log, LogBuilder};

use common::{Settings, SimHooks, pause};

const DIR: &str = "/wal";

/// What the log must hold: `[first, head)`, with each entry's bytes.
struct Model {
    first: u64,
    head: u64,
    entries: BTreeMap<u64, Vec<u8>>,
    /// The entries trimmed since the log was last checked after a crash:
    /// an automatic trim the crash cut short may leave them on disk.
    trimmed: BTreeMap<u64, Vec<u8>>,
    /// Bumped by every truncate and new log, so that an offset written again
    /// gets different bytes.
    generation: u64,
}

impl Model {
    fn copy(&self) -> Model {
        Model {
            first: self.first,
            head: self.head,
            entries: self.entries.clone(),
            trimmed: self.trimmed.clone(),
            generation: self.generation,
        }
    }

    fn new(log: &Log) -> Model {
        assert_eq!(log.first_offset(), log.head(), "a new log is empty");
        Model {
            first: log.head(),
            head: log.head(),
            entries: BTreeMap::new(),
            trimmed: BTreeMap::new(),
            generation: 0,
        }
    }

    /// The bytes the next append writes.
    fn next_entry(&self) -> Vec<u8> {
        entry_bytes(self.head, self.generation)
    }

    fn push(&mut self, bytes: Vec<u8>) {
        self.entries.insert(self.head, bytes);
        self.head += 1;
    }

    /// The log moved its first offset to `first` (a trim).
    fn trim_to(&mut self, first: u64) {
        assert!(
            first >= self.first,
            "the first offset only grows: {} -> {first}",
            self.first
        );
        assert!(
            first <= self.head,
            "the first offset {first} stays at or below the head {}",
            self.head
        );
        let kept = self.entries.split_off(&first);
        self.trimmed.append(&mut self.entries);
        self.entries = kept;
        self.first = first;
    }

    /// `truncate(head)`, which the log accepted.
    fn truncate(&mut self, head: u64) {
        self.generation += 1;
        if head <= self.first {
            self.reset(head);
        } else {
            self.entries.split_off(&head);
            self.head = head;
        }
    }

    /// The log emptied, or made again, at `head`.
    fn reset(&mut self, head: u64) {
        self.generation += 1;
        self.entries.clear();
        self.trimmed.clear();
        self.first = head;
        self.head = head;
    }

    fn bytes(&self, offset: u64) -> &[u8] {
        self.entries
            .get(&offset)
            .unwrap_or_else(|| panic!("the model has {offset} in [{}, {})", self.first, self.head))
    }
}

/// The bytes of the entry written at `offset` in `generation`: the two
/// numbers, then filler that follows from them; mostly small, sometimes
/// spanning blocks.
fn entry_bytes(offset: u64, generation: u64) -> Vec<u8> {
    let mut bytes = common::entry(offset ^ (generation << 40));
    bytes.truncate(common::MAX_ENTRY - 8);
    bytes[..8].copy_from_slice(&offset.to_le_bytes());
    bytes.extend_from_slice(&generation.to_le_bytes());
    bytes
}

/// Polls `future` once without waiting: `Some` with its output if it was
/// ready.
async fn poll_once<F: Future>(future: F) -> Option<F::Output> {
    let mut future = pin!(future);
    poll_fn(|cx| {
        Poll::Ready(match future.as_mut().poll(cx) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        })
    })
    .await
}

/// Appends at an offset other than the model's next one, too low or too
/// high: refused at once with `OutOfOrder`, taking no offset. Whatever it
/// wrote would show in the checks against the model.
fn append_out_of_order(log: &Log, model: &Model) {
    let offset = if model.head > 0 && compio_sim::rand::chance(0.5) {
        compio_sim::rand::range(model.head.saturating_sub(20)..model.head)
    } else {
        model.head + compio_sim::rand::range(1..20)
    };
    let mut append = pin!(log.append(offset, &entry_bytes(offset, model.generation)));
    let polled = append
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(
        matches!(
            &polled,
            Poll::Ready(Err(Error::OutOfOrder { offset: got, expected }))
                if *got == offset && *expected == model.head
        ),
        "an append at {offset} with the next offset {}: {polled:?}",
        model.head
    );
    assert_eq!(
        log.next_offset(),
        model.head,
        "a refused append takes no offset"
    );
}

/// Cursors kept across steps, and entries they returned, kept with the
/// bytes they must keep showing.
struct Held {
    cursors: Vec<HeldCursor>,
    entries: Vec<(Entry, Vec<u8>)>,
}

/// A held cursor, with the model of its acks: where it was opened, and the
/// highest offset acked.
struct HeldCursor {
    cursor: Cursor,
    start: u64,
    acked: Option<u64>,
}

impl HeldCursor {
    fn new(cursor: Cursor) -> HeldCursor {
        HeldCursor {
            start: cursor.offset(),
            cursor,
            acked: None,
        }
    }

    /// Acks `offset`, which counts only past the last ack.
    fn ack(&mut self, offset: u64) {
        self.cursor.ack(offset);
        if self.acked.is_none_or(|acked| offset > acked) {
            self.acked = Some(offset);
        }
        assert_eq!(
            self.cursor.acked(),
            self.acked,
            "acks are cumulative and only move forward"
        );
    }

    /// Rewinds to just after the last ack, or to where the cursor started.
    fn rewind(&mut self) {
        let at = self.cursor.offset();
        self.cursor.rewind();
        assert_eq!(
            self.cursor.offset(),
            self.acked.map_or(self.start, |acked| acked + 1),
            "a cursor at {at} opened at {} and acked to {:?} rewinds after the ack",
            self.start,
            self.acked
        );
    }
}

/// Reads up to `count` entries with `cursor`, below the head, checking
/// each; keeps some of them. Returns false when an automatic trim took the
/// cursor's next entry away meanwhile.
async fn advance(
    cursor: &mut Cursor,
    count: u64,
    model: &Model,
    kept: &mut Vec<(Entry, Vec<u8>)>,
) -> bool {
    for _ in 0..count {
        let at = cursor.offset();
        if at >= model.head {
            return true;
        }
        let read = match cursor.next().await {
            Ok(read) => read.expect("the log is open"),
            Err(Error::Trimmed { first }) => {
                assert!(
                    first > at,
                    "a trim past {at} names a later first offset, not {first}"
                );
                return false;
            }
            Err(error) => panic!(
                "reading {at} in [{}, {}): {error:?}",
                model.first, model.head
            ),
        };
        assert_eq!(read.offset(), at, "entries come in offset order");
        assert!(
            *read == *model.bytes(at),
            "the entry at {at} has the bytes of generation {} ({} bytes read, {} expected)",
            model.generation,
            read.len(),
            model.bytes(at).len()
        );
        if compio_sim::rand::chance(0.05) && kept.len() < 32 {
            kept.push((read, model.bytes(at).to_vec()));
        }
    }
    true
}

/// After the log changed under them, each held cursor either reads on, or
/// tells why it can't: `Trimmed` below the first offset, `OutOfRange` past
/// the head. A trimmed cursor may get a snapshot instead (acked up to the
/// first offset and rewound); a cursor past the head may wait for the head
/// to pass it. Other cursors that can't read on are dropped.
async fn check_cursors(held: &mut Held, model: &Model) {
    let mut kept = Vec::new();
    for mut held_cursor in held.cursors.drain(..) {
        let mut snapshot = false;
        loop {
            let cursor = &mut held_cursor.cursor;
            let at = cursor.offset();
            if at < model.first {
                match cursor.next().await {
                    Err(Error::Trimmed { first }) => assert_eq!(
                        first, model.first,
                        "a cursor at {at} is told the first offset"
                    ),
                    other => panic!(
                        "a cursor at {at} below the first offset {}: {other:?}",
                        model.first
                    ),
                }
                if !snapshot && compio_sim::rand::chance(0.5) {
                    // A snapshot up to the first offset, then on from there
                    // (or from a later ack).
                    snapshot = true;
                    held_cursor.ack(model.first - 1);
                    held_cursor.rewind();
                    continue;
                }
            } else if at > model.head {
                match poll_once(cursor.next()).await {
                    Some(Err(Error::OutOfRange { head })) => {
                        assert_eq!(head, model.head, "a cursor at {at} is told the head");
                    }
                    other => panic!(
                        "a cursor at {at} past the head {}: {:?}",
                        model.head,
                        other.map(|result| result.map(|entry| entry.map(|entry| entry.offset())))
                    ),
                }
                if compio_sim::rand::chance(0.5) {
                    kept.push(held_cursor);
                }
            } else if advance(cursor, 1, model, &mut held.entries).await {
                kept.push(held_cursor);
            }
            break;
        }
    }
    held.cursors = kept;
    for (entry, bytes) in &held.entries {
        assert!(
            **entry == **bytes,
            "an entry held since it was read at {} keeps its bytes",
            entry.offset()
        );
    }
}

/// Checks the log's offsets against the model, after taking in what an
/// automatic trim did since the last step: it may only move the first
/// offset up to just past the commit offset.
fn sync_first(log: &Log, model: &mut Model, committed: Option<u64>) {
    let first = log.first_offset();
    if first != model.first {
        let limit = committed.map_or(model.first, |committed| committed + 1);
        assert!(
            first <= limit.max(model.first),
            "an automatic trim moved the first offset {} to {first}, past the commit offset {committed:?}",
            model.first
        );
        model.trim_to(first);
    }
    assert_eq!(log.head(), model.head, "the head");
}

/// Reads all of `[first, head)` with a new cursor.
async fn check_all(log: &Log, model: &Model) {
    let mut cursor = log
        .cursor(model.first)
        .expect("a cursor at the first offset");
    if advance(
        &mut cursor,
        model.head - model.first,
        model,
        &mut Vec::new(),
    )
    .await
    {
        assert_eq!(
            cursor.offset(),
            model.head,
            "the cursor read up to the head"
        );
    }
}

/// The commit offsets a test moves: the applied one, which the automatic
/// trims go up to, and the quorum one, at or above it; and the watches the
/// log reads them from, when the test gives it some.
struct Commits {
    /// The log gets a quorum watch.
    quorum_watch: bool,
    /// The log gets an applied watch too.
    applied_watch: bool,
    applied: Rc<Cell<Option<u64>>>,
    quorum: Cell<Option<u64>>,
    /// The watches of the log made last: applied, then quorum.
    watches: RefCell<(CommitWatch, CommitWatch)>,
}

impl Commits {
    /// No watch, a quorum watch, or both, and the offsets they start at.
    fn draw(applied: Option<u64>, quorum: Option<u64>) -> Commits {
        let quorum_watch = compio_sim::rand::chance(0.7);
        Commits {
            quorum_watch,
            applied_watch: quorum_watch && compio_sim::rand::chance(0.7),
            applied: Rc::new(Cell::new(applied)),
            quorum: Cell::new(quorum),
            watches: RefCell::new((CommitWatch::new(applied), CommitWatch::new(quorum))),
        }
    }

    /// Gives `builder` the watches the test uses.
    fn give(&self, mut builder: LogBuilder) -> LogBuilder {
        let watches = self.watches.borrow();
        if self.applied_watch {
            builder = builder
                .commit_watch(&watches.0)
                .hooks(SimHooks::new(&watches.0, 10, 0.1));
        }
        if self.quorum_watch {
            builder = builder.quorum_commit_watch(&watches.1);
        }
        builder
    }

    /// The quorum offset the log holds to, if it has a quorum watch.
    fn barrier(&self) -> Option<u64> {
        self.quorum.get().filter(|_| self.quorum_watch)
    }

    /// The applied offset, which the commit offset is too.
    fn applied(&self) -> Option<u64> {
        self.applied.get()
    }

    /// Moves both offsets forward inside `[first, head)`, the applied one
    /// at or below the quorum one.
    fn advance(&self, first: u64, head: u64) {
        if first >= head {
            return;
        }
        let quorum = compio_sim::rand::range(first..head).max(self.quorum.get().unwrap_or(0));
        let applied =
            compio_sim::rand::range(first..quorum + 1).max(self.applied.get().unwrap_or(0));
        self.quorum.set(Some(quorum));
        self.applied.set(Some(applied));
        let watches = self.watches.borrow();
        watches.1.set(quorum);
        watches.0.set(applied);
    }

    /// After a truncate to `head`: without a quorum watch, the offsets may
    /// have been cut, and go back below it.
    fn truncated(&self, head: u64) {
        if !self.quorum_watch {
            self.applied
                .set(self.applied.get().filter(|&applied| applied < head));
            self.quorum
                .set(self.quorum.get().filter(|&quorum| quorum < head));
        }
    }

    /// New watches at `applied` and `quorum`, for a log made again, or
    /// opened after a crash.
    fn renew(&self, applied: Option<u64>, quorum: Option<u64>) {
        self.applied.set(applied);
        self.quorum.set(quorum);
        *self.watches.borrow_mut() = (CommitWatch::new(applied), CommitWatch::new(quorum));
    }
}

/// The formats the log is opened with.
#[derive(Clone, Copy, Debug)]
enum Formats {
    V2,
    V1,
    /// V1 until the given reopening, V2 from it on.
    V1ToV2(u32),
}

impl Formats {
    fn draw() -> Formats {
        match compio_sim::rand::below(3) {
            0 => Formats::V2,
            1 => Formats::V1,
            _ => Formats::V1ToV2(u32::try_from(compio_sim::rand::range(1..4)).expect("small")),
        }
    }

    fn at(self, opening: u32) -> Format {
        match self {
            Formats::V2 => Format::V2,
            Formats::V1 => Format::V1,
            Formats::V1ToV2(switch) if opening < switch => Format::V1,
            Formats::V1ToV2(_) => Format::V2,
        }
    }
}

#[compio_sim::test]
async fn random_operations_match_a_model() {
    let settings = Settings::draw();
    let formats = Formats::draw();
    let commits = Commits::draw(None, None);
    // The commit offset the automatic trims go up to: the applied one.
    let committed = commits.applied.clone();
    // `initial` makes a new log at an offset, with a V1 seed.
    let open = |opening: u32, initial: Option<(u64, u32)>| {
        let mut builder =
            commits.give(settings.builder(Path::new(DIR)).format(formats.at(opening)));
        if let Some((offset, crc)) = initial {
            builder = builder.initial_offset(offset).initial_crc(crc);
        }
        builder.open()
    };
    let mut opening = 0;
    let mut log = open(opening, None).await.expect("opens");
    let mut model = Model::new(&log);
    let mut held = Held {
        cursors: Vec::new(),
        entries: Vec::new(),
    };

    let steps = compio_sim::rand::range(100..400);
    for _ in 0..steps {
        sync_first(&log, &mut model, committed.get());
        match compio_sim::rand::below(100) {
            // A burst of one to three segments' worth, all made before any
            // is awaited, with more appends while the writer works through
            // it: they land in its roll-overs, writes and syncs.
            0..4 => {
                let segments = compio_sim::rand::range(1..4);
                let mut appends = Vec::new();
                let mut bytes_appended = 0;
                let append = |model: &mut Model, appends: &mut Vec<_>| {
                    if compio_sim::rand::chance(0.05) {
                        append_out_of_order(&log, model);
                    }
                    let bytes = model.next_entry();
                    let len = bytes.len() as u64;
                    assert_eq!(log.next_offset(), model.head, "the next offset");
                    appends.push((model.head, log.append(model.head, &bytes)));
                    model.push(bytes);
                    len
                };
                while bytes_appended <= segments * settings.segment_size() {
                    bytes_appended += append(&mut model, &mut appends);
                }
                let burst_end = model.head;
                while log.head() < burst_end {
                    pause(compio_sim::rand::range(1..4)).await;
                    for _ in 0..compio_sim::rand::below(4) {
                        append(&mut model, &mut appends);
                    }
                }
                for (offset, append) in appends {
                    let got = append
                        .await
                        .unwrap_or_else(|error| panic!("append {offset}: {error:?}"));
                    assert_eq!(got.offset, offset, "appends get offsets in call order");
                }
                if compio_sim::rand::chance(0.3) {
                    commits.advance(model.first, model.head);
                }
            }
            // Appends, all made before any is awaited.
            4..40 => {
                let count = compio_sim::rand::range(1..12);
                let mut appends = Vec::new();
                for _ in 0..count {
                    if compio_sim::rand::chance(0.1) {
                        append_out_of_order(&log, &model);
                    }
                    let bytes = model.next_entry();
                    assert_eq!(log.next_offset(), model.head, "the next offset");
                    appends.push((model.head, log.append(model.head, &bytes)));
                    model.push(bytes);
                }
                for (offset, append) in appends {
                    let got = append
                        .await
                        .unwrap_or_else(|error| panic!("append {offset}: {error:?}"));
                    assert_eq!(got.offset, offset, "appends get offsets in call order");
                }
                if compio_sim::rand::chance(0.3) {
                    commits.advance(model.first, model.head);
                }
            }
            // A new cursor reads a stretch.
            40..55 => {
                let from = compio_sim::rand::range(model.first..model.head + 1);
                let mut cursor = log.cursor(from).expect("a cursor inside the log");
                let count = compio_sim::rand::range(1..200);
                advance(&mut cursor, count, &model, &mut held.entries).await;
                if held.cursors.len() < 8 && compio_sim::rand::chance(0.3) {
                    held.cursors.push(HeldCursor::new(cursor));
                }
            }
            // A held cursor reads on.
            55..65 => {
                check_cursors(&mut held, &model).await;
                if !held.cursors.is_empty() {
                    let at = usize::try_from(compio_sim::rand::below(held.cursors.len() as u64))
                        .expect("small");
                    let count = compio_sim::rand::range(1..50);
                    advance(
                        &mut held.cursors[at].cursor,
                        count,
                        &model,
                        &mut held.entries,
                    )
                    .await;
                }
            }
            // Held entries are let go.
            65..68 => {
                held.entries.clear();
            }
            // A trim by hand.
            68..76 => {
                let before = compio_sim::rand::range(model.first..model.head + 2);
                log.trim(before)
                    .await
                    .unwrap_or_else(|error| panic!("trim({before}): {error:?}"));
                let first = log.first_offset();
                let applied = commits.applied().map_or(model.first, |applied| applied + 1);
                // An applied watch caps a trim; an automatic one may go as far.
                let limit = if commits.applied_watch {
                    applied
                } else {
                    before.max(applied)
                };
                assert!(
                    first <= limit.max(model.first),
                    "trim({before}) moved the first offset {} to {first}",
                    model.first
                );
                model.trim_to(first);
                check_cursors(&mut held, &model).await;
            }
            // A truncate, sometimes past the head.
            76..84 => {
                let head = compio_sim::rand::range(model.first.saturating_sub(3)..model.head + 2);
                let barrier = commits.barrier().filter(|&quorum| head <= quorum);
                match log.truncate(head).await {
                    Err(Error::BelowCommit { commit }) => {
                        assert_eq!(Some(commit), barrier, "truncate({head}) refused");
                    }
                    Ok(()) => {
                        assert_eq!(barrier, None, "truncate({head}) cut committed entries");
                        assert!(
                            head <= model.head,
                            "truncate({head}) past the head {}",
                            model.head
                        );
                        model.truncate(head);
                    }
                    Err(Error::OutOfRange { head: at }) => {
                        assert!(head > model.head, "truncate({head}) inside the log refused");
                        assert_eq!(at, model.head, "the refusal names the head");
                    }
                    Err(other) => panic!("truncate({head}): {other:?}"),
                }
                commits.truncated(model.head);
                // The first offset is the model's, or past it by an automatic
                // trim the truncate woke.
                sync_first(&log, &mut model, committed.get());
                check_cursors(&mut held, &model).await;
            }
            // Reset in place, below, at or past the head (a snapshot
            // installed); in V1 the next entry chains from the seed.
            84..86 => {
                let head = compio_sim::rand::range(model.first.saturating_sub(50)..model.head + 50);
                let checksum = u32::try_from(compio_sim::rand::below(1 << 32)).expect("32 bits");
                let barrier = commits.barrier().filter(|&quorum| head <= quorum);
                match log.reset(head, checksum).await {
                    Err(Error::BelowCommit { commit }) => {
                        assert_eq!(Some(commit), barrier, "reset({head}) refused");
                    }
                    Ok(()) => {
                        assert_eq!(barrier, None, "reset({head}) dropped committed entries");
                        model.reset(head);
                        assert_eq!(
                            (log.first_offset(), log.head()),
                            (head, head),
                            "reset to {head}"
                        );
                        let bytes = model.next_entry();
                        assert_eq!(log.next_offset(), head, "the next append goes at {head}");
                        let got = log
                            .append(head, &bytes)
                            .await
                            .unwrap_or_else(|error| panic!("append after reset: {error:?}"));
                        model.push(bytes);
                        assert_eq!(got.offset, head, "the first entry after reset({head})");
                        let v1 = formats.at(opening) == Format::V1;
                        assert_eq!(
                            got.previous_checksum,
                            v1.then_some(checksum),
                            "the first entry after reset({head}) chains from the seed"
                        );
                    }
                    Err(other) => panic!("reset({head}): {other:?}"),
                }
                commits.truncated(model.head);
                sync_first(&log, &mut model, committed.get());
                check_cursors(&mut held, &model).await;
            }
            // Deleted and made again, before or after the head (a snapshot
            // installed).
            86..88 => {
                let head = compio_sim::rand::range(model.head.saturating_sub(50)..model.head + 50);
                let checksum = u32::try_from(compio_sim::rand::below(1 << 32)).expect("32 bits");
                log.delete().await.expect("deletes");
                // The new log gets new watches.
                commits.renew(None, None);
                for HeldCursor { cursor, .. } in &mut held.cursors {
                    match cursor.next().await {
                        Ok(None) | Err(Error::Closed) => {}
                        other => panic!(
                            "a cursor of a deleted log: {:?}",
                            other.map(|entry| entry.map(|entry| entry.offset()))
                        ),
                    }
                }
                held.cursors.clear();
                opening += 1;
                log = open(opening, Some((head, checksum)))
                    .await
                    .expect("opens anew");
                model.reset(head);
                assert_eq!(
                    (log.first_offset(), log.head()),
                    (head, head),
                    "made again at {head}"
                );
                check_cursors(&mut held, &model).await;
            }
            // Close and reopen, maybe in the next format.
            88..94 => {
                let before = log.clone();
                log.close().await.expect("closes");
                for HeldCursor { cursor, .. } in &mut held.cursors {
                    match cursor.next().await {
                        Ok(None) | Err(Error::Closed) => {}
                        other => panic!(
                            "a cursor of a closed log: {:?}",
                            other.map(|entry| entry.map(|entry| entry.offset()))
                        ),
                    }
                }
                held.cursors.clear();
                assert!(
                    matches!(
                        before.append(before.next_offset(), b"late").await,
                        Err(Error::Closed)
                    ),
                    "closed"
                );
                opening += 1;
                log = open(opening, None).await.expect("reopens");
                // Opening may run an automatic trim of what was sealed.
                assert_eq!(log.head(), model.head, "reopening keeps the head");
                sync_first(&log, &mut model, committed.get());
                check_cursors(&mut held, &model).await;
            }
            // A held cursor is acked, mostly at or below what it read, then
            // maybe rewound: a follower whose stream broke, or that skipped
            // ahead.
            94..98 => {
                check_cursors(&mut held, &model).await;
                if !held.cursors.is_empty() {
                    let at = usize::try_from(compio_sim::rand::below(held.cursors.len() as u64))
                        .expect("small");
                    let held_cursor = &mut held.cursors[at];
                    let read = held_cursor.cursor.offset();
                    let low = model.first.min(read).saturating_sub(3);
                    let high = if compio_sim::rand::chance(0.7) {
                        read
                    } else {
                        model.head + 3
                    };
                    held_cursor.ack(compio_sim::rand::range(low..high.max(low) + 1));
                    if compio_sim::rand::chance(0.7) {
                        held_cursor.rewind();
                        let count = compio_sim::rand::range(1..50);
                        let at = held_cursor.cursor.offset();
                        if (model.first..=model.head).contains(&at) {
                            advance(&mut held_cursor.cursor, count, &model, &mut held.entries)
                                .await;
                        }
                    }
                }
                check_cursors(&mut held, &model).await;
            }
            // Everything, read again.
            _ => check_all(&log, &model).await,
        }
        if compio_sim::rand::chance(0.2) {
            pause(20).await;
        }
    }
    sync_first(&log, &mut model, committed.get());
    check_all(&log, &model).await;
    log.close().await.expect("closes");
    opening += 1;
    let log = open(opening, None).await.expect("reopens");
    assert_eq!(log.head(), model.head, "the last reopening keeps the head");
    sync_first(&log, &mut model, committed.get());
    check_all(&log, &model).await;
    log.close().await.expect("closes");
}

/// The operation a life of the process was running when it died.
#[derive(Clone, Debug, Default)]
enum Pending {
    #[default]
    None,
    /// Appends from the model's head, `acked` of them acknowledged.
    Append {
        bytes: Vec<Vec<u8>>,
        acked: usize,
    },
    Trim(u64),
    Truncate(u64),
    /// Resetting the log in place at this offset.
    Reset(u64),
    /// Deleting the log and making it again at this offset.
    Recreate(u64),
    Close,
}

/// How the process dies.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// The process is killed; what it wrote stays.
    Kill,
    /// The machine loses power; what wasn't synced may be lost or torn.
    PowerLoss,
    /// The disk loses power right before or after its n-th operation under
    /// the log's directory, then the machine reboots.
    DiskCrash,
}

/// What outlives the process: the model of what it acknowledged, the
/// operation in flight, the commit offset, and its boots.
#[derive(Default)]
struct World {
    model: Option<Model>,
    pending: Pending,
    booted: u32,
    checked: u32,
}

/// Checks what a reopened log holds against the model and the operation
/// that was in flight, then makes the model match the log.
fn reconcile(
    log: &Log,
    model: &mut Model,
    pending: &Pending,
    committed: Option<u64>,
) -> Vec<(u64, Vec<u8>)> {
    let (first, head) = (log.first_offset(), log.head());
    let what = format!(
        "[{first}, {head}) after a crash with [{}, {}) acknowledged and {pending:?} in flight, commit {committed:?}",
        model.first, model.head
    );
    // The bytes each offset may hold, and how far the first offset may move.
    // Entries trimmed since the last check may be back: an automatic trim
    // records nothing in flight.
    let mut expected: BTreeMap<u64, Vec<u8>> = model.trimmed.clone();
    expected.extend(model.entries.clone());
    let mut first_limit = committed
        .map_or(model.first, |committed| committed + 1)
        .max(model.first);
    let emptied = |at: u64| first == at && head == at;
    match pending {
        Pending::Append { bytes, acked } => {
            let acked_head = model.head + *acked as u64;
            assert!(
                head >= acked_head && head <= model.head + bytes.len() as u64,
                "{what}: acknowledged appends are kept, nothing else is added"
            );
            for (at, bytes) in (model.head..).zip(bytes) {
                expected.insert(at, bytes.clone());
            }
        }
        Pending::Trim(before) => {
            first_limit = first_limit.max(*before);
            assert_eq!(head, model.head, "{what}: a trim keeps the head");
        }
        Pending::Truncate(at) if *at <= model.first && emptied(*at) => {
            expected.clear();
            first_limit = *at;
        }
        Pending::Truncate(at) => {
            assert!(
                head >= *at && head <= model.head,
                "{what}: a truncate cuts at most to its head"
            );
        }
        Pending::Reset(at) if emptied(*at) => {
            expected.clear();
            first_limit = *at;
        }
        Pending::Reset(_) => {
            // Not reset: the old log, whole; never a mix.
            assert_eq!(head, model.head, "{what}: the old log, whole");
        }
        Pending::Recreate(at) if emptied(*at) => {
            expected.clear();
            first_limit = *at;
        }
        Pending::Recreate(_) => {
            // Not deleted: a delete leaves the whole log or none of it.
            assert_eq!(head, model.head, "{what}: the old log, whole");
        }
        Pending::None | Pending::Close => {
            assert_eq!(head, model.head, "{what}: the head");
        }
    }
    assert!(first <= head, "{what}: first offset past the head");
    let low = expected.keys().next().copied().unwrap_or(first);
    assert!(
        first >= low.min(first_limit) && first <= first_limit.max(low),
        "{what}: the first offset"
    );
    let mut kept = Vec::new();
    for at in first..head {
        let bytes = expected
            .get(&at)
            .unwrap_or_else(|| panic!("{what}: no entry may be at {at}"));
        kept.push((at, bytes.clone()));
    }
    model.generation += 1;
    model.first = first;
    model.head = head;
    model.entries = kept.iter().cloned().collect();
    model.trimmed.clear();
    kept
}

/// One life: reopen, check against the model, then run operations until
/// killed, recording each before it starts.
async fn crash_life(
    world: Rc<std::cell::RefCell<World>>,
    commits: Rc<Commits>,
    settings: Settings,
    formats: Formats,
) {
    let boot = {
        let mut world = world.borrow_mut();
        world.booted += 1;
        world.booted
    };
    let disk = compio_sim::fs::Disk::current();
    let committed = commits.applied.clone();
    // This process's watches, at what the last one set.
    commits.renew(commits.applied(), commits.quorum.get());
    // A log made at `initial` when the directory holds none.
    let open = |initial: u64| {
        commits
            .give(settings.builder(Path::new(DIR)))
            .format(formats.at(boot - 1))
            .initial_offset(initial)
            .open()
    };
    // A delete that was cut short may have left no log: it is made again
    // where the delete was to make it.
    let initial = match world.borrow().pending {
        Pending::Recreate(at) => at,
        _ => 0,
    };
    let opened = open(initial).await;
    let mut log = match opened {
        Ok(log) => log,
        // The disk crashed again while the log opened: the next boot checks.
        Err(_) if disk.is_crashed() => return std::future::pending().await,
        Err(error) => panic!("the log opens after a crash: {error:?}"),
    };
    let mut model = {
        let world = world.borrow_mut();
        let pending = world.pending.clone();
        // The saved model stays as it was until this boot's check is done,
        // should the disk crash again before.
        match &world.model {
            None => Model::new(&log),
            Some(saved) => {
                let mut model = saved.copy();
                reconcile(&log, &mut model, &pending, committed.get());
                model
            }
        }
    };
    if !read_checked(&log, &model, &disk).await {
        return std::future::pending().await;
    }
    if let Some(quorum) = commits.barrier() {
        assert!(
            quorum < model.head,
            "boot {boot}: the log keeps what the quorum {quorum} committed, head {}",
            model.head
        );
    } else {
        commits.truncated(model.head);
    }
    {
        let mut world = world.borrow_mut();
        world.pending = Pending::None;
        world.model = Some(model.copy());
        world.checked = boot;
    }
    // Runs `op` with `pending` recorded; an error is fine only once the disk
    // crashed, and then the life waits for the end.
    macro_rules! settle {
        ($result:expr) => {
            match $result {
                Ok(value) => value,
                Err(error) if disk.is_crashed() => {
                    let _ = error;
                    std::future::pending::<()>().await;
                    unreachable!()
                }
                Err(error) => panic!("boot {boot}: {error:?}"),
            }
        };
    }
    let set = |model: &Model, pending: Pending| {
        let mut world = world.borrow_mut();
        world.pending = pending;
        let saved = world.model.as_mut().expect("saved");
        saved.first = model.first;
        saved.head = model.head;
        saved.entries.clone_from(&model.entries);
        saved.trimmed.clone_from(&model.trimmed);
        saved.generation = model.generation;
    };
    loop {
        sync_first(&log, &mut model, committed.get());
        set(&model, Pending::None);
        match compio_sim::rand::below(100) {
            0..60 => {
                let bytes: Vec<Vec<u8>> = (0..compio_sim::rand::range(1..12))
                    .map(|at| entry_bytes(model.head + at, model.generation))
                    .collect();
                set(
                    &model,
                    Pending::Append {
                        bytes: bytes.clone(),
                        acked: 0,
                    },
                );
                let appends: Vec<_> = (model.head..)
                    .zip(&bytes)
                    .map(|(offset, bytes)| log.append(offset, bytes))
                    .collect();
                for (acked, append) in appends.into_iter().enumerate() {
                    let got = settle!(append.await);
                    assert_eq!(
                        got.offset,
                        model.head + acked as u64,
                        "offsets in call order"
                    );
                    if let Pending::Append { acked: seen, .. } = &mut world.borrow_mut().pending {
                        *seen = acked + 1;
                    }
                }
                for bytes in bytes {
                    model.push(bytes);
                }
                if compio_sim::rand::chance(0.5) {
                    commits.advance(model.first, model.head);
                }
            }
            60..70 => {
                let before = compio_sim::rand::range(model.first..model.head + 2);
                set(&model, Pending::Trim(before));
                settle!(log.trim(before).await);
                let first = log.first_offset();
                model.trim_to(first);
            }
            70..78 => {
                // Never at or below the quorum offset, which it refuses.
                let low = commits
                    .barrier()
                    .map_or(model.first.saturating_sub(3), |quorum| quorum + 1);
                let head = compio_sim::rand::range(low..model.head + 1);
                set(&model, Pending::Truncate(head));
                settle!(log.truncate(head).await);
                model.truncate(head);
                commits.truncated(model.head);
            }
            78..82 => {
                let head = compio_sim::rand::range(model.head.saturating_sub(50)..model.head + 50);
                // The new log gets new watches, from before the delete: once
                // it starts, a crash may leave the new log.
                commits.renew(None, None);
                set(&model, Pending::Recreate(head));
                settle!(log.clone().delete().await);
                log = settle!(open(head).await);
                model.reset(head);
            }
            82..84 => {
                // Never at or below the quorum offset, which it refuses.
                let low = commits
                    .barrier()
                    .map_or(model.first.saturating_sub(50), |quorum| quorum + 1);
                let head = compio_sim::rand::range(low..model.head.max(low) + 50);
                let checksum = u32::try_from(compio_sim::rand::below(1 << 32)).expect("32 bits");
                set(&model, Pending::Reset(head));
                settle!(log.reset(head, checksum).await);
                model.reset(head);
                commits.truncated(model.head);
            }
            84..90 => {
                let from = compio_sim::rand::range(model.first..model.head + 1);
                let mut cursor = log.cursor(from).expect("a cursor inside the log");
                for _ in 0..compio_sim::rand::range(1..100) {
                    let at = cursor.offset();
                    if at >= model.head {
                        break;
                    }
                    match cursor.next().await {
                        Ok(read) => {
                            let read = read.expect("the log is open");
                            assert!(*read == *model.bytes(at), "the entry at {at}");
                        }
                        // An automatic trim went past it.
                        Err(Error::Trimmed { .. }) => break,
                        Err(_) if disk.is_crashed() => std::future::pending::<()>().await,
                        Err(error) => panic!("reading {at}: {error:?}"),
                    }
                }
            }
            90..92 => {
                set(&model, Pending::Close);
                settle!(log.clone().close().await);
                std::future::pending::<()>().await;
            }
            _ => pause(30).await,
        }
        pause(3).await;
    }
}

/// Reads `[first, head)` as [`check_all`] does; false when the disk
/// crashed meanwhile.
async fn read_checked(log: &Log, model: &Model, disk: &compio_sim::fs::Disk) -> bool {
    let mut cursor = log
        .cursor(model.first)
        .expect("a cursor at the first offset");
    while cursor.offset() < model.head {
        let at = cursor.offset();
        match cursor.next().await {
            Ok(read) => {
                let read = read.expect("the log is open");
                assert!(*read == *model.bytes(at), "the entry at {at} after a crash");
            }
            Err(Error::Trimmed { .. }) => return true,
            Err(_) if disk.is_crashed() => return false,
            Err(error) => panic!(
                "reading {at} in [{}, {}) after a crash: {error:?}",
                model.first, model.head
            ),
        }
    }
    true
}

async fn crash_against_model(fault: Fault) {
    let settings = Settings::draw();
    let formats = Formats::draw();
    let world = Rc::new(std::cell::RefCell::new(World::default()));
    let commits = Rc::new(Commits::draw(None, None));
    let host = compio_sim::machine::add("log", compio_sim::machine::add_datacenter());
    let process = {
        let (world, commits) = (world.clone(), commits.clone());
        compio_sim::process::spawn_on(host, "log", move || {
            crash_life(world.clone(), commits.clone(), settings, formats)
        })
    };
    let disk = compio_sim::fs::Disk::from_machine(host);
    for _ in 0..compio_sim::rand::range(2..8) {
        match fault {
            Fault::Kill => {
                pause(300).await;
                compio_sim::process::restart(process);
            }
            Fault::PowerLoss => {
                pause(300).await;
                compio_sim::machine::reboot(host);
            }
            Fault::DiskCrash => {
                let point = if compio_sim::rand::chance(0.5) {
                    compio_sim::fs::CrashPoint::Before
                } else {
                    compio_sim::fs::CrashPoint::After
                };
                let nth = compio_sim::rand::range(1..300);
                disk.crash_at(nth, point, compio_sim::fs::OpFilter::any().under(DIR));
                let mut waited = 0;
                while !disk.is_crashed() && waited < 3000 {
                    pause(10).await;
                    waited += 1;
                }
                disk.stop_failing();
                compio_sim::machine::kill(host);
                if disk.is_crashed() {
                    disk.restart();
                }
                compio_sim::machine::reboot(host);
            }
        }
    }
    // Wait for a boot after the last crash to check the log.
    let last = world.borrow().booted;
    while world.borrow().checked < last {
        pause(10).await;
    }
    compio_sim::machine::kill(host);
}

#[compio_sim::test]
async fn kills_mid_operation_match_a_model() {
    crash_against_model(Fault::Kill).await;
}

#[compio_sim::test]
async fn power_loss_mid_operation_matches_a_model() {
    crash_against_model(Fault::PowerLoss).await;
}

#[compio_sim::test]
async fn disk_crash_at_any_operation_matches_a_model() {
    crash_against_model(Fault::DiskCrash).await;
}
