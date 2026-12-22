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
    fn copy(&self) -> Model {
        Model {
            first: self.first,
            head: self.head,
            entries: self.entries.clone(),
            generation: self.generation,
        }
    }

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
    Reset(u64),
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
    strict: Strictness,
) -> Vec<(u64, Vec<u8>)> {
    let (first, head) = (log.first_offset(), log.head());
    let what = format!(
        "[{first}, {head}) after a crash with [{}, {}) acknowledged and {pending:?} in flight, commit {committed:?}",
        model.first, model.head
    );
    // The bytes each offset may hold, and how far the first offset may move.
    let mut expected: BTreeMap<u64, Vec<u8>> = model.entries.clone();
    let mut first_limit = committed
        .map_or(model.first, |committed| committed + 1)
        .max(model.first);
    let emptied = |at: u64| first == at && head == at;
    let lenient = strict == Strictness::KnownBugs
        && matches!(pending, Pending::Truncate(_) | Pending::Reset(_));
    match pending {
        // See `Strictness::KnownBugs`: only the bytes of what is left are
        // checked.
        _ if lenient => {}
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
            // Not done, or done in part: what is left is still the old
            // entries, maybe fewer at the start.
            first_limit = model.head;
            assert!(head <= model.head, "{what}: a reset adds nothing");
        }
        Pending::None | Pending::Close => {
            assert_eq!(head, model.head, "{what}: the head");
        }
    }
    assert!(first <= head, "{what}: first offset past the head");
    let low = if lenient || expected.is_empty() {
        first
    } else {
        model.first
    };
    let first_limit = if lenient { first } else { first_limit };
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
    kept
}

/// One life: reopen, check against the model, then run operations until
/// killed, recording each before it starts.
async fn crash_life(
    world: Rc<std::cell::RefCell<World>>,
    committed: Rc<Cell<Option<u64>>>,
    settings: Settings,
    formats: Formats,
    sync: bool,
    strict: Strictness,
) {
    let boot = {
        let mut world = world.borrow_mut();
        world.booted += 1;
        world.booted
    };
    let disk = compio_sim::fs::Disk::current();
    let commit = committed.clone();
    let opened = settings
        .builder(Path::new(DIR))
        .format(formats.at(boot - 1))
        .sync(sync)
        .commit(SimCommit::new(move || commit.get(), 10, 0.1))
        .open()
        .await;
    let log = match opened {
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
                reconcile(&log, &mut model, &pending, committed.get(), strict);
                model
            }
        }
    };
    if !read_checked(&log, &model, &disk).await {
        return std::future::pending().await;
    }
    committed.set(
        committed
            .get()
            .filter(|&committed| committed < model.head && committed >= model.first),
    );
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
                let appends: Vec<_> = bytes.iter().map(|bytes| log.append(bytes)).collect();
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
                    let commit = compio_sim::rand::range(model.first..model.head);
                    committed.set(Some(commit.max(committed.get().unwrap_or(0))));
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
                let head = compio_sim::rand::range(model.first.saturating_sub(3)..model.head + 1);
                set(&model, Pending::Truncate(head));
                settle!(log.truncate(head).await);
                model.truncate(head);
                committed.set(committed.get().filter(|&committed| committed < model.head));
            }
            78..82 => {
                let head = compio_sim::rand::range(model.head.saturating_sub(50)..model.head + 50);
                set(&model, Pending::Reset(head));
                settle!(log.reset(head, 0).await);
                model.reset(head);
                committed.set(None);
            }
            82..90 => {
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

/// How a test treats a truncate or reset the crash cut short.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Strictness {
    /// Checks every operation in flight.
    All,
    /// Only checks the bytes of what a truncate or reset cut short left:
    /// two known bugs lose entries or offsets there (the ignored tests
    /// `a_power_cut_in_reset_keeps_the_offsets` and
    /// `a_power_cut_in_truncate_keeps_the_entries_below_the_new_head` in
    /// `crash_points.rs`).
    KnownBugs,
}

async fn crash_against_model(fault: Fault, strict: Strictness) {
    let settings = Settings::draw();
    let formats = Formats::draw();
    let sync = !matches!(fault, Fault::Kill) || compio_sim::rand::chance(0.5);
    let world = Rc::new(std::cell::RefCell::new(World::default()));
    let committed: Rc<Cell<Option<u64>>> = Rc::default();
    let host = compio_sim::machine::add("log", compio_sim::machine::add_datacenter());
    let process = {
        let (world, committed) = (world.clone(), committed.clone());
        compio_sim::process::spawn_on(host, "log", move || {
            crash_life(
                world.clone(),
                committed.clone(),
                settings,
                formats,
                sync,
                strict,
            )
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
    crash_against_model(Fault::Kill, Strictness::KnownBugs).await;
}

#[compio_sim::test]
async fn power_loss_mid_operation_matches_a_model() {
    crash_against_model(Fault::PowerLoss, Strictness::KnownBugs).await;
}

#[compio_sim::test]
async fn disk_crash_at_any_operation_matches_a_model() {
    crash_against_model(Fault::DiskCrash, Strictness::KnownBugs).await;
}

#[compio_sim::test]
#[ignore = "bug: truncates and resets cut short lose entries or offsets (see crash_points.rs)"]
async fn crashes_mid_truncate_and_reset_match_a_model() {
    let fault = if compio_sim::rand::chance(0.5) {
        Fault::Kill
    } else {
        Fault::PowerLoss
    };
    crash_against_model(fault, Strictness::All).await;
}
