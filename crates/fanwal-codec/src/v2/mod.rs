//! Format V2, fanwal's own: records framed into fragments in 32 KiB blocks
//! with a chained CRC (`record/`), each holding a batch of entries
//! (`batch/`).

pub(crate) mod batch;
pub(crate) mod record;
