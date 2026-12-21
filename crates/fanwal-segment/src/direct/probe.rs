use std::path::Path;

use crate::error::SegmentError;

/// Whether the file system holding `dir` supports direct I/O: opens a file
/// with `O_DIRECT` there and writes one page to it.
#[cfg(target_os = "linux")]
pub(crate) async fn probe(dir: &Path) -> Result<bool, SegmentError> {
    use compio::BufResult;
    use compio::fs::OpenOptions;
    use compio::io::AsyncWriteAtExt;

    use crate::direct::{AlignedBuf, PAGE_SIZE};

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
    match compio::fs::remove_file(&path).await {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    result
}

/// No direct I/O outside Linux.
#[cfg(not(target_os = "linux"))]
pub(crate) async fn probe(_dir: &Path) -> Result<bool, SegmentError> {
    Ok(false)
}

#[cfg(test)]
mod tests;
