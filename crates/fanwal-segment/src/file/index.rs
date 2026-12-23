use std::io;
use std::path::Path;

use compio::BufResult;
use compio::fs::{File, OpenOptions};
use compio::io::{AsyncReadAtExt, AsyncWriteAtExt};

/// Writes `bytes` as the whole file at `path`, created or truncated. The
/// file is not synced: a V1 index that doesn't survive a crash is rebuilt
/// from its segment.
///
/// # Errors
///
/// When the file can't be written.
pub async fn write_index_file(path: &Path, bytes: Vec<u8>) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .await?;
    let BufResult(result, _) = file.write_all_at(bytes, 0).await;
    result?;
    file.close().await
}

/// Writes `bytes` as the whole file at `path`, created or truncated, and
/// syncs it: for an index with no CRC, which a crash must not leave torn.
/// The directory isn't synced: an index file that is missing is rebuilt.
///
/// # Errors
///
/// When the file can't be written or synced.
pub async fn write_index_file_durable(path: &Path, bytes: Vec<u8>) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .await?;
    let BufResult(result, _) = file.write_all_at(bytes, 0).await;
    result?;
    file.sync_all().await?;
    file.close().await
}

/// The bytes of the file at `path`, or `None` when there is no such file.
///
/// # Errors
///
/// When the file exists and can't be read.
pub async fn read_index_file(path: &Path) -> io::Result<Option<Vec<u8>>> {
    let file = match File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let len = usize::try_from(file.metadata().await?.len())
        .map_err(|_| io::Error::other("an index file larger than memory"))?;
    let BufResult(result, bytes) = file.read_exact_at(Vec::with_capacity(len), 0).await;
    result?;
    file.close().await?;
    Ok(Some(bytes))
}

/// Removes the file at `path`, if there is one.
///
/// # Errors
///
/// When it exists and can't be removed.
pub async fn remove_file_if_exists(path: &Path) -> io::Result<()> {
    match compio::fs::remove_file(path).await {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

#[cfg(test)]
#[path = "../tests/file/index.rs"]
mod tests;
