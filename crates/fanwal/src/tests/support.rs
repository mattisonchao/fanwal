//! What the unit tests share: temporary directories on the real file
//! system, the I/O mode the run asks for, logs small enough that a test
//! crosses chunk and segment boundaries, and a waker that counts its wakes.
//!
//! `FANWAL_IO_MODE=buffered` (`just test-buffered`) forces the buffered
//! fallback; otherwise a log uses direct I/O where the file system has it.

use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Poll, Wake, Waker};

use crate::state::Shared;
use crate::{Buffer, Format, IoMode, Log, LogBuilder, Permits};

/// The smallest chunk: one block.
pub(crate) const CHUNK: usize = 32 << 10;

/// A segment of four chunks.
pub(crate) const SEGMENT: u64 = 4 * CHUNK as u64;

/// A temporary directory, removed when dropped.
pub(crate) fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir().expect("a temporary directory")
}

/// The I/O mode `FANWAL_IO_MODE` asks for.
pub(crate) fn io_mode() -> IoMode {
    match std::env::var("FANWAL_IO_MODE").as_deref() {
        Ok("buffered") => IoMode::Buffered,
        Ok("direct") => IoMode::Direct,
        _ => IoMode::Auto,
    }
}

/// A buffer whose whole memory, `memory` bytes, is its minimum: it never
/// takes from its permits after it is built.
pub(crate) fn own_buffer(memory: usize) -> Buffer {
    Buffer::builder(&Permits::new(memory))
        .min(memory)
        .build()
        .expect("the permits have it all")
}

/// A V2 log with small chunks and segments.
pub(crate) fn builder(dir: &Path) -> LogBuilder {
    Log::builder(dir)
        .io_mode(io_mode())
        .chunk_size(CHUNK)
        .segment_size(SEGMENT)
        .buffer(&own_buffer(16 * CHUNK))
        .max_entry_size(16 << 10)
}

/// A V1 log with small chunks and segments, whose entries may be larger
/// than a chunk.
pub(crate) fn v1_builder(dir: &Path) -> LogBuilder {
    Log::builder(dir)
        .format(Format::V1)
        .io_mode(io_mode())
        .chunk_size(CHUNK)
        .segment_size(SEGMENT)
        .buffer(&own_buffer(16 * CHUNK))
        .max_entry_size(40 << 10)
}

/// The entry with `offset`: its size and bytes follow from the offset.
pub(crate) fn entry(offset: u64) -> Vec<u8> {
    let len = usize::try_from(offset * 37 % 700 + 1).expect("small");
    let start = usize::try_from(offset % 256).expect("small");
    (0..len)
        .map(|at| u8::try_from((start + at) % 256).expect("a byte"))
        .collect()
}

/// Appends `entry(offset)` for each offset, all before awaiting any, and
/// checks the offsets they get.
pub(crate) async fn append_all(log: &Log, offsets: Range<u64>) {
    let appends: Vec<_> = offsets
        .clone()
        .map(|offset| log.append(offset, &entry(offset)))
        .collect();
    for (append, offset) in appends.into_iter().zip(offsets) {
        let got = append.await.expect("the append succeeds").offset;
        assert_eq!(got, offset, "appends get offsets in call order");
    }
}

/// Reads `[from, to)` with a new cursor and checks each entry.
pub(crate) async fn read_all(log: &Log, from: u64, to: u64) {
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
}

/// The state every handle of `log` shares.
pub(crate) fn shared(log: &Log) -> Rc<Shared> {
    log.shared().clone()
}

/// The names of the files in `dir`, sorted.
pub(crate) fn file_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("the directory lists")
        .map(|entry| {
            entry
                .expect("a directory entry")
                .file_name()
                .into_string()
                .expect("a UTF-8 name")
        })
        .collect();
    names.sort();
    names
}

/// The path of the V2 segment with `base` in `dir`.
pub(crate) fn v2_path(dir: &Path, base: u64) -> PathBuf {
    Format::V2.segment_path(dir, base)
}

/// The path of the V1 segment with `base` in `dir`.
pub(crate) fn v1_path(dir: &Path, base: u64) -> PathBuf {
    Format::V1.segment_path(dir, base)
}

/// Counts the wakes of the wakers made from it.
#[derive(Debug, Default)]
pub(crate) struct WakeCount(AtomicUsize);

impl WakeCount {
    /// A waker that counts its wakes here, and the count.
    pub(crate) fn waker() -> (Waker, Arc<WakeCount>) {
        let count = Arc::new(WakeCount::default());
        (Waker::from(count.clone()), count)
    }

    /// The wakes so far.
    pub(crate) fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Wake for WakeCount {
    fn wake(self: Arc<WakeCount>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// Returns `Pending` once, waking the task at once: lets every other ready
/// task run.
pub(crate) async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// Stops `log` as a failed write would, with a cause that says "a test".
pub(crate) fn fail(log_shared: &Shared) {
    log_shared
        .state
        .borrow_mut()
        .fail(Arc::new(io::Error::other("a test stopped the log")));
}

/// Whether `error` is [`crate::Error::Failed`] with the cause [`fail`] gives.
pub(crate) fn is_test_failure(error: &crate::Error) -> bool {
    matches!(error, crate::Error::Failed(cause) if cause.to_string() == "a test stopped the log")
}
