//! A roll-over takes the next segment file made ready beside the writer
//! and renames it. Power is lost at each of the file operations around it,
//! and the preparation fails, and no acknowledged entry is ever lost.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::path::Path;
use std::time::Duration;

use compio_sim::fs::{CrashPoint, Disk, DiskOp, OpFilter};
use fanwal::{Format, Log};

use common::{Appender, Settings, check_range, pause};

const DIR: &str = "/wal";

/// The file operations of a roll-over and of making the next file ready,
/// not the data writes.
fn roll_over_ops() -> OpFilter {
    OpFilter::any().under(DIR).kinds([
        DiskOp::Open,
        DiskOp::Truncate,
        DiskOp::Rename,
        DiskOp::DirSync,
        DiskOp::Unlink,
        DiskOp::Stat,
    ])
}

/// Appends batches until an append fails or `batches` were acknowledged;
/// returns the last offset acknowledged.
async fn append_until_failure(log: &Log, batches: usize) -> Option<u64> {
    let appender = Appender::new(log);
    let mut acked = None;
    for _ in 0..batches {
        let pending: Vec<_> = (0..compio_sim::rand::range(1..8))
            .map(|_| appender.append())
            .collect();
        let mut failed = false;
        for append in pending {
            match append.await {
                Ok(meta) => {
                    assert!(!failed, "no append succeeds after one fails");
                    acked = Some(meta.offset);
                }
                Err(_) => failed = true,
            }
        }
        if failed {
            break;
        }
        pause(2).await;
    }
    acked
}

/// Reopens the log in `dir` and checks it holds every entry up to `acked`,
/// then rolls it over a few more times.
async fn reopen_and_check(settings: Settings, format: Format, acked: Option<u64>) {
    let dir = Path::new(DIR);
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("the log opens after the crash");
    if let Some(acked) = acked {
        assert!(
            log.head() > acked,
            "head {} is past the last acknowledged offset {acked}",
            log.head()
        );
    }
    check_range(&log, log.first_offset(), log.head()).await;
    let more = append_until_failure(&log, 60).await;
    assert!(more.is_some(), "the reopened log takes appends");
    check_range(&log, log.first_offset(), log.head()).await;
    log.close().await.expect("closes");
}

/// Loses power before or after one of the first file operations of
/// roll-overs, picked by the seed, while appending.
async fn crash_during_roll_overs(format: Format) {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings
        .builder(dir)
        .format(format)
        .sync(true)
        .open()
        .await
        .expect("opens");
    let point = if compio_sim::rand::chance(0.5) {
        CrashPoint::Before
    } else {
        CrashPoint::After
    };
    Disk::current().crash_at(compio_sim::rand::range(1..60), point, roll_over_ops());
    let acked = append_until_failure(&log, 400).await;
    drop(log);
    let disk = Disk::current();
    disk.stop_failing();
    if disk.is_crashed() {
        disk.restart();
    } else {
        disk.power_loss();
        disk.restart();
    }
    reopen_and_check(settings, format, acked).await;
}

#[compio_sim::test]
async fn power_lost_around_a_roll_over_loses_no_acknowledged_entry() {
    crash_during_roll_overs(Format::V2).await;
}

#[compio_sim::test]
async fn v1_power_lost_around_a_roll_over_loses_no_acknowledged_entry() {
    crash_during_roll_overs(Format::V1).await;
}

/// Fails one operation on the next file while it is made ready: the
/// roll-over creates the segment as it would without one, and the log goes
/// on.
async fn failed_preparation(format: Format) {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings
        .builder(dir)
        .format(format)
        .recycle_segments(0)
        .open()
        .await
        .expect("opens");
    let filter = OpFilter::any()
        .under(Path::new(DIR).join("next.seg"))
        .kinds([DiskOp::Open, DiskOp::Truncate, DiskOp::Stat, DiskOp::Unlink]);
    for _ in 0..compio_sim::rand::range(1..4) {
        Disk::current().fail_at(compio_sim::rand::range(1..12), libc::EIO, filter.clone());
    }
    let before = log.head();
    let acked = append_until_failure(&log, 300)
        .await
        .expect("appends are acknowledged");
    assert_eq!(log.head(), acked + 1, "no append failed");
    assert!(
        acked + 1 - before > 0,
        "the log went on through the failed preparations"
    );
    Disk::current().stop_failing();
    check_range(&log, log.first_offset(), log.head()).await;
    log.close().await.expect("closes");
    reopen_and_check(settings, format, Some(acked)).await;
}

#[compio_sim::test]
async fn a_failed_preparation_falls_back_and_the_log_goes_on() {
    failed_preparation(Format::V2).await;
}

#[compio_sim::test]
async fn v1_a_failed_preparation_falls_back_and_the_log_goes_on() {
    failed_preparation(Format::V1).await;
}

/// The bases of the segment files in `dir`, both formats.
async fn segment_bases(dir: &Path) -> Vec<u64> {
    let mut bases: Vec<u64> = common::file_names(dir)
        .await
        .iter()
        .filter_map(|name| {
            let digits = name
                .strip_suffix(".txnx")
                .or_else(|| name.strip_suffix(".seg").filter(|stem| stem.len() == 20))?;
            digits.parse().ok()
        })
        .collect();
    bases.sort_unstable();
    bases
}

/// Holds the directory sync of the first roll-over: while it is held, no
/// entry of the new segment is acknowledged, though its first write is
/// done; once it completes, they are.
async fn held_dir_sync(format: Format) {
    let dir = Path::new(DIR);
    let log = Settings::draw()
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("opens");
    let hold = Duration::from_secs(2);
    Disk::current().pause_at(1, hold, OpFilter::any().under(DIR).kinds([DiskOp::DirSync]));
    let appender = Appender::new(&log);
    compio::runtime::spawn(async move {
        while appender.append().await.is_ok() {
            pause(2).await;
        }
    })
    .detach();
    let base = loop {
        let bases = segment_bases(dir).await;
        if bases.len() > 1 {
            break bases[bases.len() - 1];
        }
        pause(2).await;
    };
    compio::time::sleep(hold / 2).await;
    assert!(
        log.head() <= base,
        "head {} passed the new segment's base {base} before its name was durable",
        log.head()
    );
    compio::time::sleep(hold).await;
    assert!(log.head() > base, "acknowledged once the sync is done");
    check_range(&log, log.first_offset(), log.head()).await;
}

#[compio_sim::test]
async fn nothing_in_a_new_segment_is_acknowledged_before_its_name_is_durable() {
    held_dir_sync(Format::V2).await;
}

#[compio_sim::test]
async fn v1_nothing_in_a_new_segment_is_acknowledged_before_its_name_is_durable() {
    held_dir_sync(Format::V1).await;
}

/// Loses power right after a V1 roll-over, while the sealed segment's
/// index may not be written yet: reopening rebuilds it, and closing leaves
/// an index next to every sealed segment, as the Go WAL reads them.
#[compio_sim::test]
async fn v1_power_lost_before_a_sealed_index_is_written() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings
        .builder(dir)
        .format(Format::V1)
        .sync(true)
        .open()
        .await
        .expect("opens");
    let appender = Appender::new(&log);
    let mut acked = None;
    let rolled = compio_sim::rand::range(1..4);
    while segment_bases(dir).await.len() <= usize::try_from(rolled).expect("small") {
        acked = Some(appender.append().await.expect("appends succeed").offset);
    }
    let disk = Disk::current();
    disk.power_loss();
    drop(log);
    disk.restart();

    let log = settings
        .builder(dir)
        .format(Format::V1)
        .open()
        .await
        .expect("reopens");
    let acked = acked.expect("appends were acknowledged");
    assert!(log.head() > acked, "every acknowledged entry is there");
    check_range(&log, log.first_offset(), log.head()).await;
    append_until_failure(&log, 100).await;
    log.close().await.expect("closes");
    let names = common::file_names(dir).await;
    let bases = segment_bases(dir).await;
    for base in &bases[..bases.len() - 1] {
        assert!(
            names.contains(&format!("{base}.idxx")),
            "sealed segment {base} has its index: {names:?}"
        );
    }
}
