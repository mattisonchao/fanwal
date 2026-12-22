use std::io;
use std::path::Path;

use compio::fs::{File, OpenOptions};

/// Opens a segment file for reading and writing. With `direct`, reads and
/// writes bypass the page cache (`O_DIRECT` on Linux, `F_NOCACHE` on macOS).
/// With `sync`, each write is durable when it completes (`O_DSYNC` on Linux).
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
    let _ = sync;
    let file = options.open(path).await?;
    bypass_cache_after_open(&file, direct)?;
    Ok(file)
}

/// Opens a segment file for reading only. With `direct`, reads bypass the
/// page cache (`O_DIRECT` on Linux, `F_NOCACHE` on macOS).
pub(crate) async fn open_read_only(path: &Path, direct: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(target_os = "linux")]
    if direct {
        options.custom_flags(libc::O_DIRECT);
    }
    let file = options.open(path).await?;
    bypass_cache_after_open(&file, direct)?;
    Ok(file)
}

/// Turns on direct I/O for an open file where it is set after opening:
/// `F_NOCACHE` on macOS. Elsewhere it is set when the file is opened, or not
/// at all.
fn bypass_cache_after_open(file: &File, direct: bool) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    if direct {
        return set_no_cache(file);
    }
    let _ = (file, direct);
    Ok(())
}

/// Sets `F_NOCACHE` on `file`, so its reads and writes bypass the page cache.
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
fn set_no_cache(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: the descriptor belongs to `file`, which the borrow keeps open;
    // F_NOCACHE takes an integer argument and touches no memory of ours.
    let result = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) };
    if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/file/open.rs"]
mod tests;
