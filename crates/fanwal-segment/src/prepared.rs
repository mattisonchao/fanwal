use std::path::{Path, PathBuf};

use compio::fs::File;

use crate::any::AnySegment;
use crate::error::SegmentError;
use crate::file::{next_path, open_segment_file, remove_file_if_exists};

/// A segment file made ready ahead of a roll-over, open and at least the
/// segment's length, under a name no log reads as a segment: a spare kept
/// for reuse (`free-<base>.seg`), or a new file of zeros at
/// [`next_path`]. [`install`](PreparedFile::install) names it after its
/// base offset, so a roll-over takes one rename.
#[derive(Debug)]
pub struct PreparedFile {
    file: File,
    path: PathBuf,
    spare: bool,
    direct: bool,
    sync: bool,
}

impl PreparedFile {
    /// Opens the spare at `spare`, or, without one, creates a new file of
    /// zeros at [`next_path`] in `dir` (replacing one left there), and makes
    /// it at least `len` bytes long. Nothing is synced: the file holds no
    /// data, and the rename that installs it is made durable with its
    /// directory.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn prepare(
        dir: &Path,
        len: u64,
        direct: bool,
        sync: bool,
        spare: Option<&Path>,
    ) -> Result<PreparedFile, SegmentError> {
        let (path, file) = match spare {
            Some(spare) => (
                spare.to_owned(),
                open_segment_file(spare, false, direct, sync).await?,
            ),
            None => {
                let path = next_path(dir);
                // A new file only: one left behind may hold data.
                remove_file_if_exists(&path).await?;
                let file = open_segment_file(&path, true, direct, sync).await?;
                (path, file)
            }
        };
        if file.metadata().await?.len() < len {
            file.set_len(len).await?;
        }
        Ok(PreparedFile {
            file,
            path,
            spare: spare.is_some(),
            direct,
            sync,
        })
    }

    /// Where the file is now.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether it is a spare, not a new file.
    #[must_use]
    pub fn is_spare(&self) -> bool {
        self.spare
    }

    /// Renames the file to `path` and makes it the segment whose first
    /// entry is `base`. The new name is not durable until the caller syncs
    /// the directory.
    ///
    /// # Errors
    ///
    /// When the rename fails; the file then keeps its name.
    pub async fn install(self, path: &Path, base: u64) -> Result<AnySegment, SegmentError> {
        compio::fs::rename(&self.path, path).await?;
        Ok(AnySegment::from_file(
            self.file,
            base,
            self.direct,
            self.sync,
        ))
    }

    /// Closes the file; a new one is removed, a spare stays.
    ///
    /// # Errors
    ///
    /// When closing or removing fails.
    pub async fn discard(self) -> Result<(), SegmentError> {
        self.file.close().await?;
        if !self.spare {
            remove_file_if_exists(&self.path).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/prepared.rs"]
mod tests;
