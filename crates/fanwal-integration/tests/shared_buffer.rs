//! Many logs share one small buffer, as the logs of a thread do in a server
//! with a log per shard: each is appended to, read by cursors fast and slow,
//! and trimmed, while the others take the buffer's room. Some runs split the
//! logs between two buffers over one permits, as two threads would. Every cursor reads every entry of its
//! own log, a closed, deleted or dropped log gives its share back, and
//! acknowledged appends of every log survive process crashes and disk
//! faults.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use compio_sim::process;
use fanwal::{Buffer, Error, Log, Permits};

use common::{Appender, BLOCK, CHUNK, Settings, check_range, entry, pause};

fn dir(log: usize) -> PathBuf {
    Path::new("/wal").join(log.to_string())
}

/// Appends `total` entries to `log` in small batches, trimming now and then.
async fn write(log: Log, total: u64) {
    let appender = Appender::new(&log);
    while log.head() < total {
        let pending: Vec<_> = (0..compio_sim::rand::range(1..6))
            .map(|_| appender.append())
            .collect();
        for append in pending {
            append.await.expect("appends succeed");
        }
        if compio_sim::rand::chance(0.02) {
            let before = compio_sim::rand::below(log.head() + 1);
            log.trim(before).await.expect("trim succeeds");
        }
        pause(3).await;
    }
}

/// Reads `log` from `from` until `total`, carrying on past trims.
async fn read(log: Log, from: u64, total: u64, slow: bool) {
    let Ok(mut cursor) = log.cursor(from) else {
        return;
    };
    let mut next = from;
    while next < total {
        match cursor.next().await {
            Ok(Some(found)) => {
                assert_eq!(found.offset(), next, "entries come in offset order");
                assert!(*found == *entry(next), "the entry at {next} is intact");
                next += 1;
            }
            Err(Error::Trimmed { first }) => {
                next = first;
                cursor = log.cursor(first).expect("a cursor at the first offset");
            }
            other => panic!("cursor at {next}: {other:?}"),
        }
        if slow {
            pause(20).await;
        }
    }
}

#[compio_sim::test]
async fn logs_sharing_a_small_buffer_read_every_entry() {
    let settings = Settings::draw();
    let count = usize::try_from(compio_sim::rand::range(2..17)).expect("small");
    // Room for two to four blocks a log, or less when the logs are many.
    let per_log = usize::try_from(compio_sim::rand::range(2..5)).expect("small");
    let memory = BLOCK * (per_log * count).min(32);
    let permits = Permits::new(memory);
    let split = compio_sim::rand::chance(0.5);
    let buffers: Vec<Buffer> = (0..if split { 2 } else { 1 })
        .map(|_| {
            let min = compio_sim::rand::below(memory as u64 / 2 + 1);
            Buffer::builder(&permits)
                .min(usize::try_from(min).expect("small"))
                .build()
                .expect("half the memory is free for each")
        })
        .collect();
    let mut logs = Vec::new();
    for at in 0..count {
        let log = settings
            .builder(&dir(at))
            .buffer(&buffers[at % buffers.len()])
            .open()
            .await
            .expect("opens");
        logs.push(log);
    }

    let mut tasks = Vec::new();
    let mut readers = 0;
    for log in &logs {
        let total = compio_sim::rand::range(100..600);
        tasks.push(compio::runtime::spawn(write(log.clone(), total)));
        for _ in 0..compio_sim::rand::range(0..4) {
            pause(30).await;
            let from = compio_sim::rand::range(log.first_offset()..log.head() + 1);
            let slow = compio_sim::rand::chance(0.3);
            tasks.push(compio::runtime::spawn(read(log.clone(), from, total, slow)));
            readers += 1;
        }
    }
    for task in tasks {
        task.await.expect("a task finishes");
    }
    let used = || buffers.iter().map(Buffer::used).sum::<usize>();
    // The limit is soft: chunks held when the last ones were cached stay
    // until the next insert makes room. A writer holds its tail chunk; a
    // cursor, its chunk and its decoded record's.
    assert!(
        used() <= memory + (count + 2 * readers) * CHUNK,
        "{buffers:?} over the permits by more than what was held"
    );
    assert!(permits.used() <= memory, "the permits never go over");

    // Each way out gives back the log's share, and only its share.
    for log in logs {
        let before = used();
        match compio_sim::rand::below(3) {
            0 => log.close().await.expect("closes"),
            1 => log.delete().await.expect("deletes"),
            _ => drop(log),
        }
        assert!(used() <= before, "a log leaving frees memory");
    }
    assert_eq!(used(), 0, "every log gave its chunks back");
    drop(buffers);
    assert_eq!(permits.used(), 0, "every buffer gave its memory back");
}

/// What the test keeps across the process's lives: per log, the highest
/// offset any incarnation saw acknowledged; and the boots.
#[derive(Default)]
struct Seen {
    acked: Vec<Cell<Option<u64>>>,
    booted: Cell<u32>,
    checked: Cell<u32>,
}

/// One life of the process: open every log on one buffer, check each holds
/// what was acknowledged, then append to all of them, with reads, until
/// killed; meanwhile one log's disk may fail.
async fn life(seen: Rc<Seen>, settings: Settings, memory: usize) {
    let boot = seen.booted.get() + 1;
    seen.booted.set(boot);
    Disk::current().stop_failing();
    let buffer = Buffer::builder(&Permits::new(memory))
        .min(memory / 2)
        .build()
        .expect("new permits have room");
    let mut logs = Vec::new();
    for (at, acked) in seen.acked.iter().enumerate() {
        let log = settings
            .builder(&dir(at))
            .buffer(&buffer)
            .open()
            .await
            .expect("the log opens after a crash");
        if let Some(acked) = acked.get() {
            assert!(log.head() > acked, "log {at} kept what it acknowledged");
        }
        check_range(&log, log.first_offset(), log.head()).await;
        logs.push(log);
    }
    seen.checked.set(boot);

    if compio_sim::rand::chance(0.5) {
        let failing = compio_sim::rand::below(logs.len() as u64);
        let failing = usize::try_from(failing).expect("small");
        Disk::current().fail_at(
            compio_sim::rand::range(1..40),
            libc::EIO,
            OpFilter::any().under(dir(failing)).kinds([DiskOp::Write]),
        );
    }
    for (at, log) in logs.into_iter().enumerate() {
        let appender = Appender::new(&log);
        let seen = seen.clone();
        let reader = log.clone();
        compio::runtime::spawn(async move {
            loop {
                // A log whose disk failed takes no more appends.
                let Ok(appended) = appender.append().await else {
                    break;
                };
                let acked = &seen.acked[at];
                if acked.get().is_none_or(|last| appended.offset > last) {
                    acked.set(Some(appended.offset));
                }
                if compio_sim::rand::chance(0.05) {
                    let from = reader.first_offset();
                    check_range(&reader, from, reader.head().min(from + 50)).await;
                }
                pause(5).await;
            }
        })
        .detach();
    }
}

#[compio_sim::test]
async fn acknowledged_appends_of_every_log_survive_crashes_and_disk_faults() {
    let settings = Settings::draw();
    let count = usize::try_from(compio_sim::rand::range(2..9)).expect("small");
    let memory = BLOCK * usize::try_from(compio_sim::rand::range(2..12)).expect("small");
    let seen = Rc::new(Seen {
        acked: (0..count).map(|_| Cell::new(None)).collect(),
        ..Seen::default()
    });
    let server = {
        let seen = seen.clone();
        process::spawn("logs", move || life(seen.clone(), settings, memory))
    };
    let mut before_last = 0;
    for _ in 0..compio_sim::rand::range(2..5) {
        pause(400).await;
        before_last = seen.booted.get();
        process::restart(server);
    }
    while seen.checked.get() <= before_last {
        pause(10).await;
    }
    process::kill(server);
    assert!(
        seen.acked.iter().any(|acked| acked.get().is_some()),
        "some appends were acknowledged"
    );
}
