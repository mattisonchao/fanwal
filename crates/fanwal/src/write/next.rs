use std::rc::Rc;

use compio::runtime::JoinHandle;
use fanwal_codec::log_number;
use fanwal_segment::{PreparedFile, remove_file_if_exists, spare_path};

use crate::log::Format;
use crate::state::Shared;

/// The next segment file, made ready while the writer fills the segment
/// before it: a spare of a V2 log (`spare` is the base it had), or a new
/// file of zeros. V1 never reuses a file: its segments start as zeros.
pub(crate) struct Prepared {
    pub(crate) file: PreparedFile,
    pub(crate) spare: Option<u64>,
}

/// The task making the next segment file ready. It fails with the spare it
/// took, if any, for the writer to keep.
pub(crate) type Preparing = JoinHandle<Result<Prepared, Option<u64>>>;

/// Starts making the next segment file ready, in a task of its own: takes a
/// spare (V2), or creates a new file and sizes it, and opens it.
pub(crate) fn prepare(shared: &Rc<Shared>) -> Preparing {
    let options = &shared.options;
    let format = options.format;
    let spare = match format {
        Format::V1 => None,
        Format::V2 => shared.state.borrow_mut().spares.pop(),
    };
    let log = Rc::downgrade(shared);
    let dir = shared.dir.clone();
    let len = format.file_len(options.segment_size);
    let (direct, sync) = (shared.direct, options.sync);
    compio::runtime::spawn(async move {
        let path = spare.map(|base| spare_path(&dir, base));
        match PreparedFile::prepare(&dir, len, direct, sync, path.as_deref()).await {
            Ok(file) => {
                // On disk and counted from now until the writer takes it.
                if let Some(shared) = log.upgrade() {
                    shared.state.borrow_mut().next_file = true;
                    shared.files_changed();
                }
                Ok(Prepared { file, spare })
            }
            Err(_) => Err(spare),
        }
    })
}

/// The file `preparing` made ready, to start the segment with `base`, or
/// `None` when it failed or can't serve that base; the writer then creates
/// the segment as it would without one.
pub(crate) async fn take(
    shared: &Rc<Shared>,
    preparing: Preparing,
    base: u64,
) -> Option<PreparedFile> {
    let result = preparing.await;
    shared.state.borrow_mut().next_file = false;
    let file = match result {
        // Old fragments carry the old base's log number; a spare with the
        // same one could pass for new data, so it isn't reused.
        Ok(Ok(Prepared {
            file,
            spare: Some(old),
        })) if log_number(old) == log_number(base) => {
            let path = file.path().to_owned();
            // A spare left on disk is found again on the next open.
            let _ = file.discard().await;
            let _ = remove_file_if_exists(&path).await;
            None
        }
        Ok(Ok(Prepared { file, .. })) => Some(file),
        Ok(Err(Some(spare))) => {
            shared.state.borrow_mut().spares.push(spare);
            None
        }
        Ok(Err(None)) | Err(_) => None,
    };
    shared.files_changed();
    file
}

/// Waits for `preparing` and lets its file go: a new file is removed, a
/// spare stays on disk (and is kept again when the log goes on).
pub(crate) async fn discard(shared: &Rc<Shared>, preparing: Preparing) {
    let result = preparing.await;
    shared.state.borrow_mut().next_file = false;
    match result {
        Ok(Ok(Prepared { file, spare })) => {
            // A new file left behind is removed on the next open.
            let _ = file.discard().await;
            if let Some(spare) = spare {
                shared.state.borrow_mut().spares.push(spare);
            }
        }
        Ok(Err(Some(spare))) => shared.state.borrow_mut().spares.push(spare),
        Ok(Err(None)) | Err(_) => {}
    }
    shared.files_changed();
}

#[cfg(test)]
#[path = "../tests/write/next.rs"]
mod tests;
