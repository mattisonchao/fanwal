//! Appends resolve in offset order: when one resolves `Ok`, the appends
//! made before it are durable too, so an app awaits the last append of a
//! batch to know the batch is durable. Checked under truncates, close and
//! a failed disk.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::path::Path;

use compio::runtime::JoinHandle;
use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::{EntryMeta, Error};

use common::{Appender, Settings, check_range, pause};

const DIR: &str = "/wal";

async fn joined<T>(task: JoinHandle<T>) -> T {
    task.await.expect("the task finishes")
}

/// Checks that the `Ok` results of `results`, in call order, are a prefix
/// with consecutive offsets.
fn assert_ok_prefix(results: &[Result<EntryMeta, Error>], what: &str) {
    let durable = results.iter().take_while(|result| result.is_ok()).count();
    assert!(
        results[durable..].iter().all(Result::is_err),
        "{what}: an append resolved Ok after an earlier one failed: {results:?}"
    );
    let offsets: Vec<u64> = results[..durable]
        .iter()
        .map(|result| result.as_ref().expect("ok").offset)
        .collect();
    assert!(
        offsets.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "{what}: offsets in call order: {offsets:?}"
    );
}

#[compio_sim::test]
async fn appends_resolve_in_order_under_truncates_and_close() {
    let settings = Settings::draw();
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    let appender = Appender::new(&log);
    // Per stretch between truncates: each append's result, awaited by a
    // task of its own.
    let mut stretches = vec![Vec::new()];
    for _ in 0..compio_sim::rand::range(10..40) {
        for _ in 0..compio_sim::rand::range(1..15) {
            let append = appender.append();
            stretches
                .last_mut()
                .expect("a stretch")
                .push(compio::runtime::spawn(append));
        }
        if compio_sim::rand::chance(0.2) {
            let head = if compio_sim::rand::chance(0.5) {
                compio_sim::rand::range(log.first_offset()..log.head() + 1)
            } else {
                // Below the first offset: empties the log.
                compio_sim::rand::range(0..log.first_offset() + 1)
            };
            log.truncate(head).await.expect("truncates");
            stretches.push(Vec::new());
        }
        pause(5).await;
    }
    // Close with appends in flight: it writes them.
    log.clone().close().await.expect("closes");
    let head = log.head();
    let last = stretches.len() - 1;
    for (at, stretch) in stretches.into_iter().enumerate() {
        let mut results = Vec::new();
        for task in stretch {
            results.push(joined(task).await);
        }
        assert_ok_prefix(&results, &format!("stretch {at}"));
        if at == last {
            assert!(
                results.iter().all(Result::is_ok),
                "close wrote the appends in flight: {results:?}"
            );
        }
    }
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), head, "what resolved is on disk");
    check_range(&log, log.first_offset(), head).await;
}

#[compio_sim::test]
async fn appends_resolve_in_order_when_the_disk_fails() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings.builder(dir).open().await.expect("opens");
    let appender = Appender::new(&log);
    Disk::current().fail_at(
        compio_sim::rand::range(1..40),
        libc::EIO,
        OpFilter::any().under(dir).kinds([DiskOp::Write]),
    );
    let mut tasks = Vec::new();
    loop {
        let batch: Vec<_> = (0..compio_sim::rand::range(1..6))
            .map(|_| compio::runtime::spawn(appender.append()))
            .collect();
        let mut failed = false;
        for task in batch {
            let result = joined(task).await;
            failed |= result.is_err();
            tasks.push(result);
        }
        if failed {
            break;
        }
        pause(3).await;
    }
    assert_ok_prefix(&tasks, "before and after the failure");
    assert!(
        tasks
            .iter()
            .filter_map(|result| result.as_ref().err())
            .all(|error| matches!(error, Error::WriteFailed(_))),
        "the failed write failed the appends not yet durable: {tasks:?}"
    );
    let head = log.head();
    let next = appender.append().await.expect("the log recovered");
    assert_eq!(next.offset, head, "the offsets go on with no hole");
    let last = tasks
        .iter()
        .filter_map(|result| result.as_ref().ok())
        .next_back();
    drop(log);
    Disk::current().stop_failing();
    let log = settings.builder(dir).open().await.expect("reopens");
    if let Some(last) = last {
        assert!(log.head() > last.offset, "every durable entry is there");
    }
    check_range(&log, log.first_offset(), log.head()).await;
    log.close().await.expect("closes");
}
