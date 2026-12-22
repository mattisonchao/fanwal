//! Helpers shared by the unit tests.

use std::path::Path;

use fanwal_codec::{RecordAssembler, RecordWriter, Step, chain_seed, log_number, next_fragment};

use crate::io_mode::{IoMode, resolve_io_mode};

/// The size the tests give a segment file.
pub(crate) const SEGMENT_SIZE: u64 = 1 << 20;

/// A temporary directory next to the build, not in the system's temporary
/// directory, which may be a tmpfs where direct I/O isn't supported.
pub(crate) fn temp_dir() -> tempfile::TempDir {
    let exe = std::env::current_exe().expect("the test binary's path");
    let build = exe
        .parent()
        .and_then(Path::parent)
        .expect("the test binary is in <target>/<profile>/deps");
    let root = build.join("tmp");
    std::fs::create_dir_all(&root).expect("the build's temporary directory");
    tempfile::tempdir_in(root).expect("a temporary directory")
}

/// Whether to test with direct I/O in `dir`. `FANWAL_IO_MODE=buffered`
/// forces the buffered fallback and `direct` requires direct I/O; otherwise
/// direct I/O is used where the file system supports it.
pub(crate) async fn direct_io(dir: &Path) -> bool {
    let mode = match std::env::var("FANWAL_IO_MODE").as_deref() {
        Ok("buffered") => IoMode::Buffered,
        Ok("direct") => IoMode::Direct,
        _ => IoMode::Auto,
    };
    resolve_io_mode(dir, mode)
        .await
        .expect("the I/O mode FANWAL_IO_MODE asks for")
}

/// `len` bytes that differ with `seed`.
pub(crate) fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|at| u8::try_from(at % 251).expect("below 251") ^ seed)
        .collect()
}

/// Frames `records` as the segment with `base` holds them from its start.
pub(crate) fn frame(base: u64, records: &[&[u8]]) -> Vec<u8> {
    let mut writer = RecordWriter::new(log_number(base));
    let mut out = Vec::new();
    for record in records {
        writer.write(record, &mut out);
    }
    out
}

/// Reads the records from the start of `bytes`, a segment with `base`.
pub(crate) fn records(base: u64, bytes: &[u8]) -> Vec<Vec<u8>> {
    let log = log_number(base);
    let mut crc = chain_seed(log);
    let mut position = 0usize;
    let mut out = Vec::new();
    let mut assembler = RecordAssembler::new();
    loop {
        let at = position.min(bytes.len());
        match next_fragment(&bytes[at..], position as u64, crc, log) {
            Step::Padding(skip) => position += skip,
            Step::Fragment(fragment) => {
                if assembler
                    .push(fragment.kind, fragment.payload)
                    .expect("fragments in order")
                {
                    out.push(assembler.take());
                }
                position += fragment.size;
                crc = fragment.crc;
            }
            Step::End(_) => return out,
        }
    }
}
