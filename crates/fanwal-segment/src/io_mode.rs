use std::path::Path;

use crate::error::SegmentError;

/// How a log does its file I/O.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IoMode {
    /// Direct I/O where the file system supports it, else buffered.
    #[default]
    Auto,
    /// Direct I/O (`O_DIRECT`); opening fails where it isn't supported.
    Direct,
    /// Buffered I/O through the page cache.
    Buffered,
}

/// Whether a log in `dir` uses direct I/O, given `mode`. `Auto` and `Direct`
/// probe the directory's file system with a small direct write.
///
/// # Errors
///
/// [`SegmentError::DirectUnsupported`] when `mode` is `Direct` and the probe
/// fails; [`SegmentError::Io`] when the probe can't run at all.
pub async fn resolve_io_mode(dir: &Path, mode: IoMode) -> Result<bool, SegmentError> {
    match mode {
        IoMode::Buffered => Ok(false),
        IoMode::Direct => {
            if probe(dir).await? {
                Ok(true)
            } else {
                Err(SegmentError::DirectUnsupported {
                    dir: dir.to_path_buf(),
                })
            }
        }
        IoMode::Auto => probe(dir).await,
    }
}

#[cfg(target_os = "linux")]
async fn probe(dir: &Path) -> Result<bool, SegmentError> {
    use compio::BufResult;
    use compio::fs::OpenOptions;
    use compio::io::AsyncWriteAtExt;

    use crate::aligned_buf::{AlignedBuf, PAGE_SIZE};

    fn unsupported(error: &std::io::Error) -> bool {
        matches!(error.raw_os_error(), Some(libc::EINVAL | libc::EOPNOTSUPP))
    }

    let path = dir.join(".fanwal-probe");
    let opened = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .custom_flags(libc::O_DIRECT)
        .open(&path)
        .await;
    let result = match opened {
        Err(error) if unsupported(&error) => Ok(false),
        Err(error) => Err(SegmentError::Io(error)),
        Ok(mut file) => {
            let mut page = AlignedBuf::with_capacity(PAGE_SIZE);
            page.resize(PAGE_SIZE);
            let BufResult(written, _) = file.write_all_at(page, 0).await;
            let closed = file.close().await;
            match written.and(closed) {
                Ok(()) => Ok(true),
                Err(error) if unsupported(&error) => Ok(false),
                Err(error) => Err(SegmentError::Io(error)),
            }
        }
    };
    if path.exists() {
        compio::fs::remove_file(&path).await?;
    }
    result
}

#[cfg(not(target_os = "linux"))]
async fn probe(_dir: &Path) -> Result<bool, SegmentError> {
    Ok(false)
}
