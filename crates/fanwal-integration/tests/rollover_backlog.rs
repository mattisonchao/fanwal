//! A backlog of more than a segment waits for the writer, and more appends
//! arrive while it rolls over: every append acknowledged is read back with
//! its bytes, before and after a reopen, in both formats and I/O modes.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::RefCell;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::{Append, Format, IoMode, Log, LogBuilder};

use common::{BLOCK, MAX_ENTRY, check_range, entry, own_buffer, pause};

const DIR: &str = "/wal";

fn builder(format: Format, io_mode: IoMode, segment_blocks: u64) -> LogBuilder {
    Log::builder(Path::new(DIR))
        .format(format)
        .io_mode(io_mode)
        .segment_size(BLOCK as u64 * segment_blocks)
        .buffer(&own_buffer(8 * BLOCK))
        .max_entry_size(MAX_ENTRY)
}

/// Appends more than `segments` segments' worth at once, then appends one
/// entry every few milliseconds while that backlog is written, with the file
/// operations of the roll-overs held so that appends land during them.
/// Returns each append with the offset it should get.
async fn backlog_and_appends_during_roll_overs(
    log: &Log,
    segment_size: u64,
    segments: u64,
) -> Vec<(u64, Append)> {
    let filter = OpFilter::any().under(DIR).kinds([
        DiskOp::Open,
        DiskOp::Rename,
        DiskOp::Truncate,
        DiskOp::DirSync,
    ]);
    for n in 1..=16 {
        Disk::current().pause_at(n, Duration::from_millis(5), filter.clone());
    }
    let mut appends = Vec::new();
    let mut bytes = 0;
    while bytes < segments * segment_size {
        let offset = log.next_offset_for_tests();
        let entry = entry(offset);
        bytes += entry.len() as u64;
        appends.push((offset, log.append(&entry)));
    }
    let backlog_end = log.next_offset_for_tests();
    let during = Rc::new(RefCell::new(Vec::new()));
    let appender = {
        let log = log.clone();
        let during = during.clone();
        // Until the backlog is durable, and a little after.
        compio::runtime::spawn(async move {
            let (mut after, mut most) = (3, 5_000);
            while after > 0 && most > 0 {
                most -= 1;
                if log.head() >= backlog_end {
                    after -= 1;
                }
                let offset = log.next_offset_for_tests();
                during
                    .borrow_mut()
                    .push((offset, log.append(&entry(offset))));
                pause(3).await;
            }
        })
    };
    let _ = appender.await;
    appends.append(&mut during.borrow_mut());
    appends
}

/// Every append resolves `Ok` with the offset it was given, and the log
/// holds each one's bytes, before and after it is reopened.
async fn no_append_lost(format: Format, io_mode: IoMode) {
    let segment_blocks = compio_sim::rand::range(2..5);
    let segment_size = BLOCK as u64 * segment_blocks;
    let log = builder(format, io_mode, segment_blocks)
        .open()
        .await
        .expect("opens");
    let appends =
        backlog_and_appends_during_roll_overs(&log, segment_size, compio_sim::rand::range(2..5))
            .await;
    let count = appends.len() as u64;
    for (offset, append) in appends {
        let meta = append.await.expect("no append fails");
        assert_eq!(meta.offset, offset, "the append got its offset");
    }
    assert_eq!(log.head(), count, "every append is in the log");
    check_range(&log, 0, count).await;
    log.close().await.expect("closes");
    let log = builder(format, io_mode, segment_blocks)
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), count, "every append is in the reopened log");
    check_range(&log, 0, count).await;
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn appends_during_a_backlog_roll_over_are_kept() {
    no_append_lost(Format::V2, IoMode::Direct).await;
}

#[compio_sim::test]
async fn buffered_appends_during_a_backlog_roll_over_are_kept() {
    no_append_lost(Format::V2, IoMode::Buffered).await;
}

#[compio_sim::test]
async fn v1_appends_during_a_backlog_roll_over_are_kept() {
    no_append_lost(Format::V1, IoMode::Direct).await;
}

#[compio_sim::test]
async fn v1_buffered_appends_during_a_backlog_roll_over_are_kept() {
    no_append_lost(Format::V1, IoMode::Buffered).await;
}
