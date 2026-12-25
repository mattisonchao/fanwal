//! A directory of the Go WAL that still holds segments of its format before
//! V1 (`.txn`, read only): opened in V1 or V2, read across into the newer
//! segments, appended to, trimmed and truncated, while the machine loses
//! power at random moments. The seed picks the I/O mode and sizes.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::ops::Range;
use std::path::Path;
use std::rc::Rc;

use compio::BufResult;
use compio::fs::{File, OpenOptions};
use compio::io::AsyncWriteAtExt;
use compio_sim::{machine, process};
use fanwal::{CommitWatch, Error, Format};
use fanwal_codec::{v0, v1};

use common::{
    Appender, Settings, SimHooks, append_all, check_live, check_range, entry, exists, file_names,
    pause, remove_file, write_file,
};

const DIR: &str = "/wal";

/// The entries the Go WAL left before V1, by segment.
const OLD: [Range<u64>; 3] = [0..40, 40..90, 90..120];

/// Writes `bytes` as the file at `path`, durably.
async fn write_durable(path: &Path, bytes: Vec<u8>) {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .await
        .expect("the file opens");
    let BufResult(result, _) = file.write_all_at(bytes, 0).await;
    result.expect("the file writes");
    file.sync_all().await.expect("the file syncs");
}

/// Writes the segments of the format before V1 holding `entry(offset)` for
/// each of `segments`, preallocated with zeros as the Go WAL does, with the
/// indexes of all but the last (the one the Go WAL was writing), durably.
async fn write_old(dir: &Path, segments: &[Range<u64>]) {
    compio::fs::create_dir_all(dir)
        .await
        .expect("makes the directory");
    for (at, offsets) in segments.iter().enumerate() {
        let mut segment = Vec::new();
        let mut positions = Vec::new();
        for offset in offsets.clone() {
            let position = u32::try_from(segment.len()).expect("small");
            positions.extend_from_slice(&position.to_be_bytes());
            let bytes = entry(offset);
            let size = u32::try_from(bytes.len()).expect("small");
            segment.extend_from_slice(&size.to_be_bytes());
            segment.extend_from_slice(&bytes);
        }
        segment.resize(segment.len() + 4096, 0);
        write_durable(&dir.join(format!("{}.txn", offsets.start)), segment).await;
        if at + 1 < segments.len() {
            let index = v0::encode_index(&positions);
            write_durable(&dir.join(format!("{}.idx", offsets.start)), index).await;
        }
    }
    // The directory's entries, and the directory itself in its parent.
    for dir in [dir, dir.parent().expect("a parent")] {
        let dir = File::open(dir).await.expect("the directory opens");
        dir.sync_all().await.expect("the directory syncs");
    }
}

#[compio_sim::test]
async fn before_v1_the_go_golden_log_reads_and_goes_on() {
    // Written by the Go WAL: 0..=10 before V1, from an empty `0.txn`, then
    // 11 in V1, chained from 0.
    let golden = [
        (
            "0.txn",
            &include_bytes!("../../fanwal-codec/testdata/v0/log/0.txn")[..],
        ),
        (
            "0.idx",
            &include_bytes!("../../fanwal-codec/testdata/v0/log/0.idx")[..],
        ),
        (
            "11.txnx",
            &include_bytes!("../../fanwal-codec/testdata/v0/log/11.txnx")[..],
        ),
        (
            "11.idxx",
            &include_bytes!("../../fanwal-codec/testdata/v0/log/11.idxx")[..],
        ),
    ];
    let dir = Path::new(DIR);
    compio::fs::create_dir_all(dir)
        .await
        .expect("makes the directory");
    for (name, bytes) in golden {
        write_file(&dir.join(name), bytes.to_vec()).await;
    }
    let mut expected = Vec::new();
    let mut at = 0;
    while let v1::Step::Record(record) = v0::next_record(&golden[0].1[at..]) {
        expected.push(record.payload.to_vec());
        at += record.size;
    }
    let v1::Step::Record(last) = v1::next_record(golden[2].1) else {
        panic!("Go's V1 record");
    };
    expected.push(last.payload.to_vec());
    assert_eq!(expected.len(), 12, "Go's 12 entries");

    let settings = Settings::draw();
    let read = async |format: Format, expected: &[Vec<u8>]| {
        let log = settings
            .builder(dir)
            .format(format)
            .open()
            .await
            .expect("opens");
        assert_eq!(log.head(), expected.len() as u64);
        let mut cursor = log.cursor(0).expect("a cursor at the start");
        for (offset, bytes) in (0..).zip(expected) {
            let read = cursor.next().await.expect("reads").expect("an entry");
            assert_eq!(*read, **bytes, "entry {offset}");
            let crc = (offset == 11).then_some(last.crc);
            if offset <= 11 {
                assert_eq!(read.meta().checksum, crc, "Go's CRCs at {offset}");
            }
        }
        log
    };
    let log = read(Format::V1, &expected).await;
    let appended = log
        .append(log.next_offset(), b"fanwal")
        .await
        .expect("appends");
    assert_eq!(
        appended.previous_checksum,
        Some(last.crc),
        "Go's chain goes on"
    );
    expected.push(b"fanwal".to_vec());
    log.close().await.expect("closes");
    read(Format::V1, &expected)
        .await
        .close()
        .await
        .expect("closes");
    // Then on to V2, the old segments still read.
    let log = read(Format::V2, &expected).await;
    log.append(log.next_offset(), b"v2").await.expect("appends");
    expected.push(b"v2".to_vec());
    drop(log);
    read(Format::V2, &expected).await;
}

#[compio_sim::test]
async fn before_v1_a_segment_after_a_newer_one_is_refused() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings
        .builder(dir)
        .format(Format::V1)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..5).await;
    log.close().await.expect("closes");
    write_file(&dir.join("3.txn"), vec![0; 16]).await;
    for format in [Format::V1, Format::V2] {
        let opened = settings.builder(dir).format(format).open().await;
        assert!(
            matches!(opened, Err(Error::UnsupportedFormat { .. })),
            "{opened:?}"
        );
    }
}

#[compio_sim::test]
async fn before_v1_trims_and_truncates_across_formats() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    write_old(dir, &OLD).await;
    let format = if compio_sim::rand::chance(0.5) {
        Format::V1
    } else {
        Format::V2
    };
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("opens");
    assert_eq!((log.first_offset(), log.head()), (0, 120));
    append_all(&log, 120..400).await;
    check_range(&log, 0, 400).await;

    log.truncate(100)
        .await
        .expect("truncates into the last old segment");
    assert_eq!(log.head(), 100);
    append_all(&log, 100..300).await;
    check_range(&log, 0, 300).await;
    log.truncate(60).await.expect("truncates into an older one");
    append_all(&log, 60..200).await;
    check_range(&log, 0, 200).await;

    log.trim(50).await.expect("trims");
    assert_eq!(log.first_offset(), 40);
    assert!(!exists(&dir.join("0.txn")).await && !exists(&dir.join("0.idx")).await);
    log.trim(60).await.expect("trims");
    assert_eq!(log.first_offset(), 60, "up to the segment truncating made");
    let names = file_names(dir).await;
    assert!(
        names
            .iter()
            .all(|name| !name.ends_with(".txn") && !name.ends_with(".idx")),
        "no file of the old format is left: {names:?}"
    );
    drop(log);
    let log = settings
        .builder(dir)
        .format(format)
        .open()
        .await
        .expect("reopens");
    assert_eq!((log.first_offset(), log.head()), (60, 200));
    check_range(&log, 60, 200).await;
}

#[derive(Default)]
struct Seen {
    /// The old entries are on disk, durably.
    seeded: Cell<bool>,
    acked: Cell<Option<u64>>,
    booted: Cell<u32>,
    checked: Cell<u32>,
}

/// One boot: writes the old segments the first time, then opens the log
/// (which seals the last old segment and rolls over), checks every
/// acknowledged entry, and appends from a few tasks while the log trims
/// itself, until the power goes. With `truncate`, a truncate into the old
/// segments runs among the appends of the first boot that opens.
async fn life(seen: Rc<Seen>, settings: Settings, format: Format, truncate: bool) {
    let boot = seen.booted.get() + 1;
    seen.booted.set(boot);
    let dir = Path::new(DIR);
    if !seen.seeded.get() {
        // What a power loss left of an earlier try.
        if exists(dir).await {
            for name in file_names(dir).await {
                remove_file(&dir.join(name)).await;
            }
        }
        write_old(dir, &OLD).await;
        seen.seeded.set(true);
        seen.acked.set(Some(OLD[2].end - 1));
    }
    // Applied and committed by a quorum: what was acknowledged, but
    // nothing yet in the boot that truncates into it.
    let committed = if truncate && boot == 1 {
        None
    } else {
        seen.acked.get()
    };
    let quorum = CommitWatch::new(committed);
    let applied = CommitWatch::new(committed);
    let log = settings
        .builder(dir)
        .format(format)
        .quorum_commit_watch(&quorum)
        .commit_watch(&applied)
        .hooks(SimHooks::new(&applied, 50, 0.2))
        .open()
        .await
        .expect("the log opens after a power loss");
    if let Some(acked) = seen.acked.get() {
        assert!(
            log.head() > acked,
            "head {} is past the last acknowledged offset {acked}",
            log.head()
        );
    }
    check_live(&log).await;
    seen.checked.set(boot);

    if truncate && boot == 1 {
        // Entries at and after the cut were acknowledged, but are dropped
        // on purpose: whether or not the truncate lands before the power
        // goes, every entry left must be the one appended at its offset.
        let cut = compio_sim::rand::range(1..OLD[2].end);
        seen.acked.set(Some(cut - 1));
        log.truncate(cut).await.expect("truncates");
        assert_eq!(log.head(), cut);
    }
    let appender = Appender::new(&log);
    for _ in 0..compio_sim::rand::range(1..4) {
        let appender = appender.clone();
        let seen = seen.clone();
        let (quorum, applied) = (quorum.clone(), applied.clone());
        compio::runtime::spawn(async move {
            loop {
                let offset = appender.append().await.expect("appends succeed").offset;
                quorum.set(offset);
                applied.set(offset);
                if seen.acked.get().is_none_or(|acked| offset > acked) {
                    seen.acked.set(Some(offset));
                }
                pause(5).await;
            }
        })
        .detach();
    }
}

/// Cuts the power a few times.
async fn lose_power(format: Format, truncate: bool) {
    let seen = Rc::new(Seen::default());
    let settings = Settings::draw();
    let host = machine::add("log", machine::add_datacenter());
    {
        let seen = seen.clone();
        process::spawn_on(host, "log", move || {
            life(seen.clone(), settings, format, truncate)
        });
    }
    let losses = compio_sim::rand::range(2..6);
    let mut before_last = 0;
    for _ in 0..losses {
        pause(400).await;
        before_last = seen.booted.get();
        machine::reboot(host);
    }
    while seen.checked.get() <= before_last {
        pause(10).await;
    }
    machine::kill(host);
    assert!(seen.seeded.get(), "the old segments were written");
}

#[compio_sim::test]
async fn before_v1_acknowledged_appends_survive_power_loss() {
    lose_power(Format::V1, false).await;
}

#[compio_sim::test]
async fn before_v1_to_v2_acknowledged_appends_survive_power_loss() {
    lose_power(Format::V2, false).await;
}

#[compio_sim::test]
async fn before_v1_a_truncate_into_old_segments_survives_power_loss() {
    let format = if compio_sim::rand::chance(0.5) {
        Format::V1
    } else {
        Format::V2
    };
    lose_power(format, true).await;
}
