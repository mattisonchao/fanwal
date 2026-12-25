//! What the simulated tests share: a log configured from the seed, entries
//! whose bytes follow from their offset, and checks of what a log holds.

#![allow(dead_code, reason = "each test binary uses part of it")]

use std::ops::Range;
use std::path::Path;
use std::time::Duration;

use fanwal::{Append, Buffer, IoMode, Log, LogBuilder, Permits};

/// A block, the unit of segment sizes: small segments and memory make a
/// short run roll segments over, evict chunks and split records across
/// blocks.
pub const BLOCK: usize = 32 << 10;

/// fanwal's chunk, the unit the cache reads and a buffer takes permits in.
pub const CHUNK: usize = 256 << 10;

/// A log's settings, drawn from the seed once per test so that every
/// reopening uses the same ones.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    io_mode: IoMode,
    segment_blocks: u64,
    memory_blocks: usize,
    min_blocks: usize,
    prefetch: usize,
    recycle: usize,
    cursor_ttl: Duration,
}

impl Settings {
    /// Settings drawn from the seed.
    pub fn draw() -> Settings {
        let small = |range: std::ops::Range<u64>| {
            usize::try_from(compio_sim::rand::range(range)).expect("small")
        };
        let memory_blocks = small(2..12);
        Settings {
            io_mode: if compio_sim::rand::chance(0.5) {
                IoMode::Direct
            } else {
                IoMode::Buffered
            },
            // Under a chunk, or a chunk and a part of one. Not 64 KiB: twice
            // the roll-overs makes the power-cut sweeps twice as slow, and the
            // smallest segment has tests of its own.
            segment_blocks: compio_sim::rand::range(4..10),
            memory_blocks,
            // All the memory is the buffer's minimum, or it takes some of it
            // from its permits.
            min_blocks: if compio_sim::rand::chance(0.5) {
                memory_blocks
            } else {
                small(0..memory_blocks as u64)
            },
            prefetch: small(0..3),
            recycle: small(0..3),
            cursor_ttl: Duration::from_millis(compio_sim::rand::range(1..200)),
        }
    }

    /// A builder for a log in `dir` with these settings.
    pub fn builder(&self, dir: &Path) -> LogBuilder {
        Log::builder(dir)
            .io_mode(self.io_mode)
            .segment_size(self.segment_size())
            .buffer(&self.buffer())
            .max_entry_size(MAX_ENTRY)
            .prefetch(self.prefetch)
            .recycle_segments(self.recycle)
            .cursor_ttl(self.cursor_ttl)
    }
}

/// The largest entry the tests append: framed, well under the smallest
/// segment.
pub const MAX_ENTRY: usize = 20 << 10;

/// The bytes of the entry at `offset`: its offset, then filler that follows
/// from it, of a length that also follows from it. Most entries are small;
/// some span blocks.
pub fn entry(offset: u64) -> Vec<u8> {
    let mut state = offset.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5851_f42d_4c95_7f2d;
    let mut next = || {
        state ^= state >> 33;
        state = state.wrapping_mul(0xff51_afd7_ed55_8ccd);
        state ^= state >> 29;
        state
    };
    let len = if next() % 16 == 0 {
        8 + usize::try_from(next() % (MAX_ENTRY as u64 - 8)).expect("small")
    } else {
        8 + usize::try_from(next() % 300).expect("small")
    };
    let mut bytes = offset.to_le_bytes().to_vec();
    while bytes.len() < len {
        bytes.push(u8::try_from(next() & 0xff).expect("a byte"));
    }
    bytes
}

/// Appends with the entry bytes of the offset each append gets, which
/// `Log::next_offset` tells.
#[derive(Clone)]
pub struct Appender {
    log: Log,
}

impl Appender {
    pub fn new(log: &Log) -> Appender {
        Appender { log: log.clone() }
    }

    /// Appends the next entry; the future resolves to its offset.
    pub fn append(&self) -> Append {
        let offset = self.log.next_offset();
        self.log.append(offset, &entry(offset))
    }
}

/// Reads `[from, to)` with a new cursor and checks every entry's offset and
/// bytes.
///
/// # Panics
///
/// When an entry is missing or wrong.
pub async fn check_range(log: &Log, from: u64, to: u64) {
    let mut cursor = log.cursor(from).expect("a cursor inside the log");
    for offset in from..to {
        let entry = cursor
            .next()
            .await
            .expect("reading succeeds")
            .expect("the log is open");
        assert_eq!(entry.offset(), offset, "entries come in offset order");
        assert!(
            *entry == *self::entry(offset),
            "the entry at {offset} has the bytes appended there"
        );
    }
}

/// Sleeps for a random time below `max_ms` milliseconds.
pub async fn pause(max_ms: u64) {
    compio::time::sleep(Duration::from_millis(compio_sim::rand::below(max_ms))).await;
}

impl Settings {
    /// The size of the log's segments.
    pub fn segment_size(&self) -> u64 {
        BLOCK as u64 * self.segment_blocks
    }

    /// The memory the log's buffer may take.
    pub fn memory_limit(&self) -> usize {
        BLOCK * self.memory_blocks
    }

    /// A new buffer of the log's own, over permits of its own.
    pub fn buffer(&self) -> Buffer {
        Buffer::builder(&Permits::new(self.memory_limit()))
            .min(BLOCK * self.min_blocks)
            .build()
            .expect("the permits have room for the minimum")
    }
}

/// Appends the entries of `offsets`, all before awaiting any, so they go in
/// one batch, and checks the offset each gets.
pub async fn append_all(log: &Log, offsets: Range<u64>) {
    let appends: Vec<_> = offsets
        .clone()
        .map(|offset| log.append(offset, &entry(offset)))
        .collect();
    for (append, offset) in appends.into_iter().zip(offsets) {
        let got = append.await.expect("the append succeeds").offset;
        assert_eq!(got, offset, "appends get offsets in call order");
    }
}

/// [`check_range`], and the cursor ends at `to`.
pub async fn read_all(log: &Log, from: u64, to: u64) {
    let mut cursor = log.cursor(from).expect("a cursor inside the log");
    for offset in from..to {
        let read = cursor
            .next()
            .await
            .expect("reading succeeds")
            .expect("the log is open");
        assert_eq!(read.offset(), offset, "entries come in offset order");
        assert!(*read == *entry(offset), "entry {offset} has its bytes");
    }
    assert_eq!(cursor.offset(), to, "the cursor is at {to}");
}

/// The names of the files in `dir`, sorted.
pub async fn file_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = compio::fs::read_dir(dir)
        .await
        .expect("the directory lists")
        .map(|entry| entry.file_name().into_string().expect("a UTF-8 name"))
        .collect();
    names.sort();
    names
}

/// The V2 segment files in `dir`, and the others the log keeps: spares
/// and the next segment file it made ready.
pub async fn segment_files(dir: &Path) -> (usize, usize) {
    let names = file_names(dir).await;
    let spares = names
        .iter()
        .filter(|name| name.starts_with("free-") || *name == "next.seg")
        .count();
    let segments = names.iter().filter(|name| name.ends_with(".seg")).count() - spares;
    (segments, spares)
}

/// Whether `path` exists.
pub async fn exists(path: &Path) -> bool {
    compio::fs::metadata(path).await.is_ok()
}

/// The bytes of the file at `path`.
pub async fn read_file(path: &Path) -> Vec<u8> {
    compio::fs::read(path).await.expect("the file reads")
}

/// Replaces the file at `path` with `bytes`.
pub async fn write_file(path: &Path, bytes: Vec<u8>) {
    compio::fs::write(path, bytes)
        .await
        .0
        .expect("the file writes");
}

/// Removes the file at `path`.
pub async fn remove_file(path: &Path) {
    compio::fs::remove_file(path)
        .await
        .expect("the file is removed");
}

/// Reads the log from its first offset to its head, checking each entry,
/// while automatic trims may run: a cursor they leave behind starts again
/// from the new first offset.
pub async fn check_live(log: &Log) {
    let head = log.head();
    let mut expected = log.first_offset();
    let mut cursor = log.cursor(expected).expect("a cursor at the first offset");
    while expected < head {
        match cursor.next().await {
            Ok(Some(entry)) => {
                assert_eq!(entry.offset(), expected, "in order");
                assert!(*entry == *self::entry(expected), "entry {expected}");
                expected += 1;
            }
            Err(fanwal::Error::Trimmed { first }) => {
                assert!(first > expected, "trimmed past the cursor");
                expected = first;
                cursor = log.cursor(first).expect("a cursor at the new first offset");
            }
            other => panic!(
                "reading {expected}: {:?}",
                other.map(|entry| entry.map(|entry| entry.offset()))
            ),
        }
    }
}

/// A buffer whose whole memory, `memory` bytes, is its minimum.
pub fn own_buffer(memory: usize) -> Buffer {
    Buffer::builder(&Permits::new(memory))
        .min(memory)
        .build()
        .expect("the permits have it all")
}

/// Hooks whose `before_trim` takes a random time below `hook_ms` and fails
/// with the chance `fail`, and checks that it is never asked past the
/// applied offset. They count the calls of each hook.
#[derive(Clone)]
pub struct SimHooks {
    applied: fanwal::CommitWatch,
    hook_ms: u64,
    fail: f64,
    /// `before_trim` calls, then their failures.
    pub before_trims: std::rc::Rc<std::cell::Cell<u64>>,
    pub failures: std::rc::Rc<std::cell::Cell<u64>>,
    /// `on_disk_full` calls.
    pub disk_full: std::rc::Rc<std::cell::Cell<u64>>,
    /// `on_seal` calls.
    pub seals: std::rc::Rc<std::cell::Cell<u64>>,
}

impl SimHooks {
    pub fn new(applied: &fanwal::CommitWatch, hook_ms: u64, fail: f64) -> SimHooks {
        SimHooks {
            applied: applied.clone(),
            hook_ms,
            fail,
            before_trims: std::rc::Rc::default(),
            failures: std::rc::Rc::default(),
            disk_full: std::rc::Rc::default(),
            seals: std::rc::Rc::default(),
        }
    }
}

impl fanwal::Hooks for SimHooks {
    async fn before_trim(&self, offset: u64) -> std::io::Result<()> {
        self.before_trims.set(self.before_trims.get() + 1);
        let applied = self.applied.get();
        assert!(
            applied.is_some_and(|applied| offset <= applied),
            "before_trim({offset}) is never past the applied offset {applied:?}"
        );
        pause(self.hook_ms).await;
        if compio_sim::rand::chance(self.fail) {
            self.failures.set(self.failures.get() + 1);
            return Err(std::io::Error::other("the hook failed"));
        }
        Ok(())
    }

    async fn on_seal(&self, _segment: fanwal::SealedSegment) {
        self.seals.set(self.seals.get() + 1);
    }

    async fn on_disk_full(&self) {
        self.disk_full.set(self.disk_full.get() + 1);
    }
}

/// Whether the Go WAL, opening a directory that holds a file `name`, takes
/// it for a segment and can't parse it: it lists `*.txn` and `*.txnx` and
/// reads the base offset in front of the extension as a decimal number,
/// failing the whole open when that isn't one.
pub fn go_wal_fails_on(name: &str) -> bool {
    let Some(stem) = name
        .strip_suffix(".txnx")
        .or_else(|| name.strip_suffix(".txn"))
    else {
        return false;
    };
    stem.parse::<i64>().is_err()
}

/// Checks that no file in `dir`, in what the disk shows now or in what a
/// power loss now would keep, is one the Go WAL would fail to open the
/// directory on (see [`go_wal_fails_on`]); `at` says when.
///
/// # Panics
///
/// When one is.
pub fn assert_go_wal_lists(dir: &Path, at: &str) {
    let disk = compio_sim::fs::Disk::current();
    for image in [disk.image(), disk.snapshot()] {
        for path in image.list() {
            if path.parent() != Some(dir) {
                continue;
            }
            let name = path.file_name().and_then(|name| name.to_str());
            assert!(
                !name.is_some_and(go_wal_fails_on),
                "{} is a name the Go WAL lists and can't parse{at}",
                path.display()
            );
        }
    }
}
