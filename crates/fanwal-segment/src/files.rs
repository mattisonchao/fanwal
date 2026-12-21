use std::io;
use std::path::{Path, PathBuf};

use compio::fs::{File, OpenOptions};

/// What a file in a log's directory is.
#[allow(
    clippy::exhaustive_enums,
    reason = "a log's directory holds only these"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileName {
    /// A segment, with its base offset.
    Segment(u64),
    /// A spare kept for reuse, with the base offset it last had.
    Spare(u64),
}

/// The path of the segment with `base` offset: the offset zero-padded to 20
/// digits, so names sort in offset order.
#[must_use]
pub fn segment_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.seg"))
}

/// The path of a spare that was the segment with `base` offset.
#[must_use]
pub fn spare_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("free-{base:020}.seg"))
}

/// What the file `name` is, or `None` for a file that isn't a log's.
#[must_use]
pub fn parse_file_name(name: &str) -> Option<FileName> {
    let stem = name.strip_suffix(".seg")?;
    let (spare, digits) = match stem.strip_prefix("free-") {
        Some(digits) => (true, digits),
        None => (false, stem),
    };
    if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let base = digits.parse().ok()?;
    Some(if spare {
        FileName::Spare(base)
    } else {
        FileName::Segment(base)
    })
}

/// Makes the directory's entries (files created, renamed or removed)
/// durable.
///
/// # Errors
///
/// When the directory can't be opened or synced.
pub async fn sync_dir(dir: &Path) -> io::Result<()> {
    let file = File::open(dir).await?;
    file.sync_all().await?;
    file.close().await
}

/// Opens a segment file for reading and writing. With `sync`, each write is
/// durable when it completes (`O_DSYNC` on Linux).
pub(crate) async fn open_segment_file(
    path: &Path,
    create: bool,
    direct: bool,
    sync: bool,
) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(create);
    #[cfg(target_os = "linux")]
    {
        let mut flags = 0;
        if direct {
            flags |= libc::O_DIRECT;
        }
        if sync {
            flags |= libc::O_DSYNC;
        }
        options.custom_flags(flags);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (direct, sync);
    options.open(path).await
}

/// Opens a segment file for reading only.
pub(crate) async fn open_read_only(path: &Path, direct: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(target_os = "linux")]
    if direct {
        options.custom_flags(libc::O_DIRECT);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = direct;
    options.open(path).await
}

/// Makes a completed write durable where opening with `O_DSYNC` doesn't: on
/// macOS that takes `F_FULLFSYNC`, elsewhere outside Linux `fdatasync`.
pub(crate) async fn sync_after_write(file: &File, sync: bool) -> io::Result<()> {
    if !sync {
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    {
        full_fsync(file)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        file.sync_data().await
    }
    #[cfg(target_os = "linux")]
    {
        let _ = file;
        Ok(())
    }
}

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
fn full_fsync(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: the descriptor belongs to `file`, which the borrow keeps open;
    // F_FULLFSYNC takes no argument and touches no memory of ours.
    let result = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) };
    if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
