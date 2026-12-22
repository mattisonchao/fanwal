//! A write to the disk fails at a random point. The log stops taking
//! appends, the appends not yet durable fail, and reopening finds every
//! acknowledged entry.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::path::Path;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::Error;

use common::{Appender, Settings, check_range, pause};

#[compio_sim::test]
async fn a_failed_write_stops_the_log_and_reopening_recovers() {
    let dir = Path::new("/wal");
    let settings = Settings::draw();
    let log = settings.builder(dir).open().await.expect("opens");
    let appender = Appender::new(&log);

    let nth = compio_sim::rand::range(1..40);
    Disk::current().fail_at(
        nth,
        libc::EIO,
        OpFilter::any().under(dir).kinds([DiskOp::Write]),
    );

    let mut acked = None;
    let failed = loop {
        let pending: Vec<_> = (0..compio_sim::rand::range(1..6))
            .map(|_| appender.append())
            .collect();
        let mut failed = None;
        for append in pending {
            match append.await {
                Ok(appended) => {
                    assert!(failed.is_none(), "no append succeeds after one fails");
                    acked = Some(appended.offset);
                }
                Err(error) => failed = Some(error),
            }
        }
        if let Some(error) = failed {
            break error;
        }
        pause(3).await;
    };
    assert!(
        matches!(failed, Error::Failed | Error::Io(_)),
        "a failed write fails the appends after it: {failed:?}"
    );
    assert!(
        matches!(log.append(b"late").await, Err(Error::Failed)),
        "a failed log takes no more appends"
    );
    drop(log);
    Disk::current().stop_failing();

    let log = settings.builder(dir).open().await.expect("reopens");
    if let Some(acked) = acked {
        assert!(log.head() > acked, "every acknowledged entry is there");
    }
    check_range(&log, log.first_offset(), log.head()).await;
    log.close().await.expect("closes");
}
