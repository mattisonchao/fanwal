use std::io;
use std::path::Path;

use compio::fs::{File, OpenOptions};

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

#[cfg(test)]
mod tests;
