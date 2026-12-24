use std::io;
use std::path::Path;

use fanwal_segment::{list_dir, remove_dir_all, sync_dir};

use crate::Error;

/// The suffix of a directory being removed, before its number:
/// `<dir>.deleting-<n>`.
const DELETING: &str = ".deleting-";

/// Removes the log in `dir` without opening it, as
/// [`Log::delete`](crate::Log::delete) does: it renames `dir` to
/// `<dir>.deleting-<n>` and syncs the parent directory, so that a crash
/// leaves either the whole log or none of it, and then removes the files
/// without blocking the thread. It also finishes any earlier delete or
/// `remove` of `dir` that failed or crashed: every `<dir>.deleting-<n>` next
/// to it goes.
///
/// A missing `dir` is not an error, so a failed `remove` can be called
/// again. The log must not be open.
///
/// # Errors
///
/// When `dir` has no final name (such as `/`) or a name that isn't UTF-8, or
/// when renaming, syncing or removing fails.
pub async fn remove(dir: impl AsRef<Path>) -> Result<(), Error> {
    let dir = dir.as_ref();
    let (parent, name) = split(dir).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} names no directory to remove", dir.display()),
        )
    })?;
    match compio::fs::metadata(dir).await {
        Ok(_) => {
            let number = deleting(parent, name).await?.max().map_or(0, |n| n + 1);
            compio::fs::rename(dir, parent.join(format!("{name}{DELETING}{number}"))).await?;
            sync_dir(parent).await?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    remove_leftovers(dir).await
}

/// Removes every `<dir>.deleting-<n>` that a delete or `remove` of `dir`
/// left behind. Does nothing for a `dir` without a UTF-8 final name.
///
/// # Errors
///
/// When the parent can't be listed or a leftover can't be removed.
pub(crate) async fn remove_leftovers(dir: &Path) -> Result<(), Error> {
    let Some((parent, name)) = split(dir) else {
        return Ok(());
    };
    for number in deleting(parent, name).await? {
        match remove_dir_all(&parent.join(format!("{name}{DELETING}{number}"))).await {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    Ok(())
}

/// `dir`'s parent (`.` for a bare name) and final name.
fn split(dir: &Path) -> Option<(&Path, &str)> {
    let name = dir.file_name()?.to_str()?;
    let parent = dir
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Some((parent, name))
}

/// The numbers `n` of the `<name>.deleting-<n>` entries in `parent`; none
/// when `parent` is missing.
async fn deleting(parent: &Path, name: &str) -> Result<impl Iterator<Item = u64>, Error> {
    let entries = match list_dir(parent).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    let name = name.to_owned();
    Ok(entries.into_iter().filter_map(move |entry| {
        let number = entry
            .to_str()?
            .strip_prefix(&name)?
            .strip_prefix(DELETING)?;
        if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        number.parse().ok()
    }))
}

#[cfg(test)]
#[path = "../tests/log/remove.rs"]
mod tests;
