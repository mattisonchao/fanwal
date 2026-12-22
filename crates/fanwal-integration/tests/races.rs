//! Changes to the log racing the tasks that use it: trims racing cursors,
//! truncates racing appends and cursors, and close or delete while cursors
//! wait and appends are in flight. Every entry a cursor returns has the
//! bytes of its offset, whatever moved under it.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::future::{Future, poll_fn};
use std::path::Path;
use std::pin::Pin;
use std::task::Poll;

use fanwal::{Append, Error, Log};

use common::{Appender, Settings, check_range, entry, exists, pause};

const DIR: &str = "/wal";

/// Polls `future` once, so that a command it sends is queued, and leaves
/// it pending.
async fn start<F: Future + Unpin>(future: &mut F) {
    poll_fn(|cx| {
        let _ = Pin::new(&mut *future).poll(cx);
        Poll::Ready(())
    })
    .await;
}

/// Reads from `from` until the log closes, checking every entry. A cursor
/// whose offset is trimmed starts again at the first offset; one past a
/// truncated head waits for the head to pass it again.
async fn read_on(log: Log, from: u64, slow: bool) {
    let Ok(mut cursor) = log.cursor(from) else {
        return;
    };
    loop {
        let at = cursor.offset();
        match cursor.next().await {
            Ok(Some(read)) => {
                assert_eq!(read.offset(), at, "entries come in offset order");
                assert!(*read == *entry(at), "the entry at {at} is intact");
            }
            Ok(None) => return,
            Err(Error::Trimmed { first }) => {
                assert!(
                    first > at,
                    "a trim past {at} names a first offset after it, not {first}"
                );
                cursor = match log.cursor(first) {
                    Ok(cursor) => cursor,
                    // Trimmed again, or closed: look again.
                    Err(Error::Trimmed { first: later }) => {
                        assert!(later > first, "the first offset only grows");
                        continue;
                    }
                    Err(Error::Closed) => return,
                    Err(other) => panic!("a cursor at the first offset {first}: {other:?}"),
                };
            }
            Err(Error::OutOfRange { head }) => {
                assert!(head < at, "a truncate moved the head {head} below {at}");
                pause(5).await;
            }
            Err(other) => panic!("cursor at {at}: {other:?}"),
        }
        if slow {
            pause(10).await;
        }
    }
}

#[compio_sim::test]
async fn trims_racing_cursors_never_strand_them() {
    let log = Settings::draw()
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    let appender = Appender::new(&log);
    let total = compio_sim::rand::range(500..2000);
    let mut readers = Vec::new();
    let writer = {
        let log = log.clone();
        compio::runtime::spawn(async move {
            while log.head() < total {
                let pending: Vec<Append> = (0..compio_sim::rand::range(1..8))
                    .map(|_| appender.append())
                    .collect();
                for append in pending {
                    append.await.expect("appends succeed");
                }
                if compio_sim::rand::chance(0.2) {
                    let before = compio_sim::rand::range(log.first_offset()..log.head() + 1);
                    log.trim(before).await.expect("trim succeeds");
                }
                pause(2).await;
            }
        })
    };
    for _ in 0..compio_sim::rand::range(2..8) {
        pause(20).await;
        // A cursor at the first offset, opened while trims run, finds an
        // entry there or a later first offset. It reads only below the
        // head: at the head it would wait for appends that may not come.
        let first = log.first_offset();
        let mut cursor = log
            .cursor(first)
            .expect("a cursor opens at the first offset");
        if first < log.head() {
            match cursor.next().await {
                Ok(Some(read)) => {
                    assert_eq!(read.offset(), first, "the first entry");
                    assert!(*read == *entry(first), "the first entry is intact");
                }
                Err(Error::Trimmed { first: later }) => {
                    assert!(later > first, "a trim since moved the first offset on");
                }
                other => panic!("a cursor at the first offset {first}: {other:?}"),
            }
        }
        let from = compio_sim::rand::range(log.first_offset()..log.head() + 1);
        let slow = compio_sim::rand::chance(0.3);
        readers.push(compio::runtime::spawn(read_on(log.clone(), from, slow)));
    }
    writer.await.expect("the writer finishes");
    check_range(&log, log.first_offset(), log.head()).await;
    // Closing ends the readers waiting at the head.
    log.close().await.expect("closes");
    for reader in readers {
        reader.await.expect("a reader finishes");
    }
}

#[compio_sim::test]
async fn truncates_racing_appends_and_cursors() {
    let settings = Settings::draw();
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    let rounds = compio_sim::rand::range(20..60);

    let mut readers = Vec::new();
    for _ in 0..compio_sim::rand::range(1..6) {
        let from = compio_sim::rand::range(log.first_offset()..log.head() + 1);
        let slow = compio_sim::rand::chance(0.3);
        readers.push(compio::runtime::spawn(read_on(log.clone(), from, slow)));
    }

    // One task appends and truncates, so it knows the offset each append
    // gets: offsets go on in call order until a truncate runs, then from
    // its new head.
    let mut next = log.head();
    let mut acked = 0;
    for _ in 0..rounds {
        assert_eq!(log.next_offset(), next, "the offset the next append gets");
        let append = |next: &mut u64| {
            let offset = *next;
            assert_eq!(log.next_offset(), offset, "next_offset follows each append");
            *next += 1;
            (offset, log.append(&entry(offset)))
        };
        let pending: Vec<(u64, Append)> = (0..compio_sim::rand::range(1..20))
            .map(|_| append(&mut next))
            .collect();
        if compio_sim::rand::chance(0.5) {
            // A truncate queued behind appends; appends made after it fail,
            // as it would drop them.
            let head = compio_sim::rand::range(log.first_offset()..log.head() + 1);
            let mut truncate = Box::pin(log.truncate(head));
            start(&mut truncate).await;
            for _ in 0..compio_sim::rand::range(0..10) {
                let late = log.append(&entry(next)).await;
                assert!(
                    matches!(late, Err(Error::OutOfRange { .. })),
                    "an append after the truncate is called: {late:?}"
                );
            }
            truncate.await.expect("the truncate succeeds");
            assert_eq!(log.head(), head, "nothing appended since");
            next = head;
        }
        for (offset, append) in pending {
            match append.await {
                Ok(got) => {
                    assert_eq!(got.offset, offset, "the offset handed out");
                    acked += 1;
                }
                Err(Error::OutOfRange { .. }) => {}
                Err(other) => panic!("append of {offset}: {other:?}"),
            }
        }
        pause(5).await;
    }
    assert!(acked > 0, "some appends were acknowledged");
    check_range(&log, log.first_offset(), log.head()).await;
    let head = log.head();
    // Closing ends the readers waiting at the head.
    log.clone().close().await.expect("closes");
    for reader in readers {
        reader.await.expect("a reader finishes");
    }
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), head, "every truncate and append survives");
    check_range(&log, log.first_offset(), head).await;
}

/// Closes (or deletes) the log while cursors wait at the head and appends
/// are in flight; returns the highest offset acknowledged.
async fn end_while_busy(log: &Log, delete: bool) -> Option<u64> {
    let appender = Appender::new(log);
    let mut readers = Vec::new();
    for _ in 0..compio_sim::rand::range(1..6) {
        // Opened here, so it exists even if the log ends before the task
        // first runs.
        let mut cursor = log.cursor(log.head()).expect("a cursor at the head");
        readers.push(compio::runtime::spawn(async move {
            loop {
                let at = cursor.offset();
                match cursor.next().await {
                    Ok(Some(read)) => {
                        assert_eq!(read.offset(), at, "in order");
                        assert!(*read == *entry(at), "the entry at {at} is intact");
                    }
                    Ok(None) => return at,
                    Err(other) => panic!("a cursor ends with None, not {other:?}"),
                }
            }
        }));
    }
    let mut appenders = Vec::new();
    for _ in 0..compio_sim::rand::range(1..5) {
        let appender = appender.clone();
        appenders.push(compio::runtime::spawn(async move {
            let mut acked = None;
            loop {
                match appender.append().await {
                    Ok(appended) => acked = Some(appended.offset),
                    Err(Error::Closed) => return acked,
                    Err(other) => panic!("an append ends with Closed, not {other:?}"),
                }
                pause(3).await;
            }
        }));
    }
    pause(200).await;
    let ended = if delete {
        log.clone().delete().await
    } else {
        log.clone().close().await
    };
    ended.expect("the log closes");
    let mut acked = None;
    for appender in appenders {
        let last = appender.await.expect("an appender finishes");
        acked = acked.max(last);
    }
    for reader in readers {
        let at = reader.await.expect("a reader finishes");
        assert!(at <= log.head(), "a reader stopped inside the log");
    }
    assert!(
        matches!(log.append(b"late").await, Err(Error::Closed)),
        "no append after the end"
    );
    assert!(matches!(log.cursor(0), Err(Error::Closed)), "nor a cursor");
    acked
}

#[compio_sim::test]
async fn close_while_cursors_wait_and_appends_are_in_flight() {
    let settings = Settings::draw();
    let dir = Path::new(DIR);
    let log = settings.builder(dir).open().await.expect("opens");
    let acked = end_while_busy(&log, false).await;
    let head = log.head();
    if let Some(acked) = acked {
        assert!(
            head > acked,
            "the head {head} is past every acknowledged append"
        );
    }
    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(log.head(), head, "close wrote everything it acknowledged");
    check_range(&log, 0, head).await;
}

#[compio_sim::test]
async fn delete_while_cursors_wait_and_appends_are_in_flight() {
    let dir = Path::new(DIR);
    let log = Settings::draw().builder(dir).open().await.expect("opens");
    end_while_busy(&log, true).await;
    assert!(!exists(dir).await, "the directory is gone");
}

/// Appends made after a truncate or reset is called, before the writer
/// runs it, would land at or past the new head: they must fail, never
/// resolve to an entry the truncate then drops.
#[compio_sim::test]
async fn appends_after_a_truncate_is_called_never_succeed_and_vanish() {
    let settings = Settings::draw();
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    let appender = Appender::new(&log);
    for _ in 0..compio_sim::rand::range(10..40) {
        let before: Vec<Append> = (0..compio_sim::rand::range(0..20))
            .map(|_| appender.append())
            .collect();
        let reset = compio_sim::rand::chance(0.3);
        let to = if reset {
            log.next_offset() + compio_sim::rand::range(0..50)
        } else {
            compio_sim::rand::range(log.first_offset()..log.next_offset() + 1)
        };
        let mut rewind: Pin<Box<dyn Future<Output = Result<(), Error>>>> = if reset {
            Box::pin(log.reset(to, 0))
        } else {
            Box::pin(log.truncate(to))
        };
        start(&mut rewind).await;
        let late: Vec<(u64, Append)> = (0..compio_sim::rand::range(1..20))
            .map(|_| (log.next_offset(), appender.append()))
            .collect();
        if compio_sim::rand::chance(0.5) {
            pause(3).await;
        }
        rewind.await.expect("the truncate succeeds");
        assert_eq!(log.head(), to, "the new head");
        for append in before {
            match append.await {
                Ok(_) | Err(Error::OutOfRange { .. }) => {}
                Err(other) => panic!("an append before the truncate: {other:?}"),
            }
        }
        for (offset, append) in late {
            match append.await {
                Err(Error::OutOfRange { .. }) => {}
                Ok(appended) => panic!(
                    "append of {offset} after the truncate to {to} was called resolved to \
                     {appended:?}, head {}",
                    log.head()
                ),
                Err(other) => panic!("append of {offset}: {other:?}"),
            }
        }
        // The log goes on from the new head.
        let next = appender.append().await.expect("appends again");
        assert_eq!(next.offset, to, "from the new head");
        check_range(&log, log.first_offset(), log.head()).await;
    }
    log.close().await.expect("closes");
}
