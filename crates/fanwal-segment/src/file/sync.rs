use std::io;
use std::path::Path;

use compio::fs::File;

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

#[cfg(test)]
#[path = "../tests/file/sync.rs"]
mod tests;
