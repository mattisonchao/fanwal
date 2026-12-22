//! A long random sequence of operations on one log, checked step by step
//! against a simple model: a first offset, a head, and the bytes of every
//! entry between them. Appends, reads, cursors and entries held across
//! steps, trims (by hand and automatic, from a commit offset), truncates,
//! resets, and closing and reopening, in V1, V2, or V1 then V2.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use fanwal::{Cursor, Entry, Error, Format, Log};

use common::{Settings, SimCommit, pause};

const DIR: &str = "/wal";

/// What the log must hold: `[first, head)`, with each entry's bytes.
struct Model {
    first: u64,
    head: u64,
    entries: BTreeMap<u64, Vec<u8>>,
    /// Bumped by every truncate and reset, so that an offset written again
    /// gets different bytes.
    generation: u64,
}

impl Model {
    fn new(log: &Log) -> Model {
        assert_eq!(log.first_offset(), log.head(), "a new log is empty");
        Model {
            first: log.head(),
            head: log.head(),
            entries: BTreeMap::new(),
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
        self.entries = self.entries.split_off(&first);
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

    /// `reset(head)`.
    fn reset(&mut self, head: u64) {
        self.generation += 1;
        self.entries.clear();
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

/// A cursor kept across steps, and an entry it returned, kept with the
/// bytes it must keep showing.
struct Held {
    cursors: Vec<Cursor>,
    entries: Vec<(Entry, Vec<u8>)>,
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
/// the head. Cursors that can't read on are dropped.
async fn check_cursors(held: &mut Held, model: &Model) {
    let mut kept = Vec::new();
    for mut cursor in held.cursors.drain(..) {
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
        } else {
            if advance(&mut cursor, 1, model, &mut held.entries).await {
                kept.push(cursor);
            }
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
    let auto_trim = compio_sim::rand::chance(0.5);
    // The commit offset the automatic trims go up to, moved by the test.
    let committed: Rc<Cell<Option<u64>>> = Rc::default();
    let open = |opening: u32| {
        let mut builder = settings.builder(Path::new(DIR)).format(formats.at(opening));
        if auto_trim {
            let committed = committed.clone();
            builder = builder.commit(SimCommit::new(move || committed.get(), 10, 0.1));
        }
        builder.open()
    };
    let mut opening = 0;
    let mut log = open(opening).await.expect("opens");
    let mut model = Model::new(&log);
    let mut held = Held {
        cursors: Vec::new(),
        entries: Vec::new(),
    };

    let steps = compio_sim::rand::range(100..400);
    for _ in 0..steps {
        sync_first(&log, &mut model, committed.get());
        match compio_sim::rand::below(100) {
            // Appends, all made before any is awaited.
            0..40 => {
                let count = compio_sim::rand::range(1..12);
                let mut appends = Vec::new();
                for _ in 0..count {
                    let bytes = model.next_entry();
                    appends.push((model.head, log.append(&bytes)));
                    model.push(bytes);
                }
                for (offset, append) in appends {
                    let got = append
                        .await
                        .unwrap_or_else(|error| panic!("append {offset}: {error:?}"));
                    assert_eq!(got.offset, offset, "appends get offsets in call order");
                }
                if compio_sim::rand::chance(0.3) {
                    let commit = compio_sim::rand::range(model.first..model.head);
                    committed.set(Some(commit.max(committed.get().unwrap_or(0))));
                }
            }
            // A new cursor reads a stretch.
            40..55 => {
                let from = compio_sim::rand::range(model.first..model.head + 1);
                let mut cursor = log.cursor(from).expect("a cursor inside the log");
                let count = compio_sim::rand::range(1..200);
                advance(&mut cursor, count, &model, &mut held.entries).await;
                if held.cursors.len() < 8 && compio_sim::rand::chance(0.3) {
                    held.cursors.push(cursor);
                }
            }
            // A held cursor reads on.
            55..65 => {
                check_cursors(&mut held, &model).await;
                if !held.cursors.is_empty() {
                    let at = usize::try_from(compio_sim::rand::below(held.cursors.len() as u64))
                        .expect("small");
                    let count = compio_sim::rand::range(1..50);
                    advance(&mut held.cursors[at], count, &model, &mut held.entries).await;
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
                let limit = before.max(committed.get().map_or(0, |committed| committed + 1));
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
                match log.truncate(head).await {
                    Ok(()) => {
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
                committed.set(committed.get().filter(|&committed| committed < model.head));
                assert_eq!(
                    log.first_offset(),
                    model.first,
                    "truncate({head}): first offset"
                );
                check_cursors(&mut held, &model).await;
            }
            // A reset, before or after the head.
            84..88 => {
                let head = compio_sim::rand::range(model.head.saturating_sub(50)..model.head + 50);
                let checksum = u32::try_from(compio_sim::rand::below(1 << 32)).expect("32 bits");
                log.reset(head, checksum)
                    .await
                    .unwrap_or_else(|error| panic!("reset({head}): {error:?}"));
                model.reset(head);
                committed.set(None);
                assert_eq!(log.first_offset(), head, "reset({head}): first offset");
                check_cursors(&mut held, &model).await;
            }
            // Close and reopen, maybe in the next format.
            88..94 => {
                let before = log.clone();
                log.close().await.expect("closes");
                for cursor in &mut held.cursors {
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
                    matches!(before.append(b"late").await, Err(Error::Closed)),
                    "closed"
                );
                opening += 1;
                log = open(opening).await.expect("reopens");
                // Opening may run an automatic trim of what was sealed.
                assert_eq!(log.head(), model.head, "reopening keeps the head");
                sync_first(&log, &mut model, committed.get());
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
    let log = open(opening).await.expect("reopens");
    assert_eq!(log.head(), model.head, "the last reopening keeps the head");
    sync_first(&log, &mut model, committed.get());
    check_all(&log, &model).await;
    log.close().await.expect("closes");
}
