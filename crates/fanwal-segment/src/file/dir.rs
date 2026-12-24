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

/// Removes `dir` and everything in it, without blocking the thread.
///
/// Under compio-sim it removes a log's directory, which holds only files,
/// through compio; otherwise it runs `std::fs::remove_dir_all` on compio's
/// blocking pool, as compio 0.19 can't list a directory.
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
        let dir = dir.to_path_buf();
        match compio::runtime::spawn_blocking(move || std::fs::remove_dir_all(dir)).await {
            Ok(result) => result,
            Err(_) => Err(io::Error::other("the directory removal stopped")),
        }
    }
}

/// Creates `dir` and any missing parents, and makes their names durable:
/// each directory that is created is synced into its parent, so a power
/// loss can't take the log's directory away with everything in it. An
/// existing `dir` is synced into its parent too, in case an earlier open
/// created it and crashed before the sync.
///
/// # Errors
///
/// When a directory can't be created or synced.
pub async fn create_dir_durable(dir: &Path) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut next = Some(dir);
    while let Some(path) = next {
        if path.as_os_str().is_empty() {
            break;
        }
        match compio::fs::metadata(path).await {
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                missing.push(path);
                next = path.parent();
            }
            Err(error) => return Err(error),
        }
    }
    if missing.is_empty() {
        missing.push(dir);
    } else {
        compio::fs::create_dir_all(dir).await?;
    }
    // Outermost first, so each name is durable before the one inside it.
    for created in missing.iter().rev() {
        let parent = created
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        super::sync_dir(parent).await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/file/dir.rs"]
mod tests;
