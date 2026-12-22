use std::path::Path;

use crate::error::SegmentError;

/// Whether the file system holding `dir` supports direct I/O: opens a file
/// there for direct I/O (`O_DIRECT` on Linux, `F_NOCACHE` on macOS) and
/// writes one page to it, then removes it.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) async fn probe(dir: &Path) -> Result<bool, SegmentError> {
    use compio::BufResult;
    use compio::io::AsyncWriteAtExt;

    use crate::direct::{AlignedBuf, PAGE_SIZE};
    use crate::file::open_segment_file;

    fn unsupported(error: &std::io::Error) -> bool {
        error
            .raw_os_error()
            .is_some_and(|code| [libc::EINVAL, libc::ENOTSUP, libc::EOPNOTSUPP].contains(&code))
    }

    let path = dir.join(".fanwal-probe");
    let result = match open_segment_file(&path, true, true, false).await {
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

/// No direct I/O outside Linux and macOS.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) async fn probe(_dir: &Path) -> Result<bool, SegmentError> {
    Ok(false)
}

#[cfg(test)]
#[path = "../tests/direct/probe.rs"]
mod tests;
