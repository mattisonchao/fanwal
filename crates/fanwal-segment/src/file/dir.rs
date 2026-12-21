use std::ffi::OsString;
use std::io;
use std::path::Path;

/// The names of the entries in `dir`, in no particular order.
///
/// Under compio-sim the listing goes through compio, so it sees the
/// simulated disk; otherwise it is `std::fs::read_dir`, which compio 0.19
/// has no counterpart for.
///
/// # Errors
///
/// When the directory can't be read.
pub async fn list_dir(dir: &Path) -> io::Result<Vec<OsString>> {
    #[cfg(compio_sim)]
    {
        Ok(compio::fs::read_dir(dir)
            .await?
            .map(|entry| entry.file_name())
            .collect())
    }
    #[cfg(not(compio_sim))]
    {
        std::fs::read_dir(dir)?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect()
    }
}

/// Removes `dir` and everything in it.
///
/// Under compio-sim it removes a log's directory, which holds only files,
/// through compio; otherwise it is `std::fs::remove_dir_all`.
///
/// # Errors
///
/// When an entry or the directory can't be removed.
pub async fn remove_dir_all(dir: &Path) -> io::Result<()> {
    #[cfg(compio_sim)]
    {
        for name in list_dir(dir).await? {
            compio::fs::remove_file(dir.join(name)).await?;
        }
        compio::fs::remove_dir(dir).await
    }
    #[cfg(not(compio_sim))]
    {
        std::fs::remove_dir_all(dir)
    }
}
