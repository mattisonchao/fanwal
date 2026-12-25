//! A replication leader streams its log to a follower on another machine
//! through one cursor, which it acks with what the follower made durable.
//! The follower loses power at random moments: the leader rewinds the
//! cursor to just after the last ack and sends again. The leader trims
//! itself, so a follower that falls behind gets `Trimmed` from the cursor
//! and installs a snapshot instead: the leader acks the snapshot's offset
//! and rewinds past it. The follower's log must always hold the leader's
//! entries, with no gap, and never lose what it reported durable.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::path::Path;
use std::rc::Rc;

use compio_sim::{machine, process};
use fanwal::{CommitSubscription, CommitWatch, Error, Format, Log};

use common::{Appender, Settings, check_live, pause};

/// What the leader sends.
enum Message {
    Entry(u64, Vec<u8>),
    /// A snapshot of everything up to this offset: the follower starts its
    /// log over just after it.
    Snapshot(u64),
}

/// The link between the leader and the follower, which outlives the
/// follower's boots.
#[derive(Default)]
struct Link {
    /// The follower's boots, and the last boot that finished its check;
    /// the leader sends to the current boot only.
    booted: Cell<u32>,
    checked: Cell<u32>,
    /// The last offset the follower holds durably.
    durable: Cell<Option<u64>>,
    /// The last snapshot the follower started to install.
    snapshot: Cell<Option<u64>>,
    snapshots: Cell<u32>,
    /// Messages to the follower, each for one boot.
    queue: RefCell<VecDeque<(u32, Message)>>,
}

/// Opens the follower's log, a new one just after `snapshot` when there
/// is none.
async fn open_follower(
    settings: Settings,
    format: Format,
    snapshot: Option<u64>,
    quorum: &CommitWatch,
) -> Log {
    settings
        .builder(Path::new("/follower"))
        .format(format)
        .quorum_commit_watch(quorum)
        .initial_offset(snapshot.map_or(0, |snapshot| snapshot + 1))
        .open()
        .await
        .expect("the follower's log opens")
}

/// One life of the follower: open its log, check it, report what it holds,
/// then append what the leader sends until the power goes.
async fn follower(link: Rc<Link>, settings: Settings, format: Format) {
    let boot = link.booted.get() + 1;
    link.booted.set(boot);
    if boot > 1 && compio_sim::rand::chance(0.5) {
        // A long outage, which the leader may trim past.
        pause(3000).await;
    }
    // Entries the follower reported durable are committed: a torn write
    // past them is dropped when the log opens.
    let mut quorum = CommitWatch::new(link.durable.get());
    let mut log = open_follower(settings, format, link.snapshot.get(), &quorum).await;
    check_live(&log).await;
    let durable = log.head().checked_sub(1);
    assert!(
        durable >= link.durable.get(),
        "boot {boot}: the follower holds up to {durable:?}, below the {:?} it reported durable",
        link.durable.get()
    );
    link.durable.set(durable);
    link.checked.set(boot);
    let mut next = log.head();
    loop {
        let message = link.queue.borrow_mut().pop_front();
        match message {
            None => pause(5).await,
            Some((to, _)) if to != boot => {}
            Some((_, Message::Entry(offset, bytes))) => {
                assert_eq!(offset, next, "the leader sends in order, from the ack");
                let appended = log
                    .append(log.next_offset(), &bytes)
                    .await
                    .expect("the follower appends");
                assert_eq!(appended.offset, offset, "the follower's offsets follow");
                next = offset + 1;
                quorum.set(offset);
                link.durable.set(Some(offset));
            }
            Some((_, Message::Snapshot(snapshot))) => {
                assert!(
                    snapshot >= next,
                    "a snapshot to {snapshot} for a follower that holds up to {next}"
                );
                link.snapshot.set(Some(snapshot));
                log.delete().await.expect("the follower's log is deleted");
                quorum = CommitWatch::new(Some(snapshot));
                log = open_follower(settings, format, Some(snapshot), &quorum).await;
                assert_eq!(
                    (log.first_offset(), log.head()),
                    (snapshot + 1, snapshot + 1),
                    "the follower's log starts after the snapshot"
                );
                next = snapshot + 1;
                link.durable.set(Some(snapshot));
            }
        }
    }
}

/// Streams the leader's log to the follower through one cursor, until
/// `done` (no more appends come) and the follower holds the whole log.
async fn leader(log: Log, link: Rc<Link>, done: Rc<Cell<bool>>) {
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let mut boot = 0;
    // A snapshot sent, which the follower hasn't installed yet.
    let mut installing = None;
    loop {
        let durable = link.durable.get();
        if link.checked.get() != boot && link.checked.get() == link.booted.get() {
            // The follower restarted: the stream broke. On from its ack.
            boot = link.checked.get();
            installing = None;
            if let Some(durable) = durable {
                cursor.ack(durable);
            }
            cursor.rewind();
        } else if let Some(durable) = durable {
            cursor.ack(durable);
        }
        if boot == 0 || link.checked.get() != link.booted.get() {
            pause(5).await;
            continue;
        }
        if let Some(snapshot) = installing {
            if durable < Some(snapshot) {
                pause(5).await;
                continue;
            }
            installing = None;
            assert_eq!(cursor.acked(), Some(snapshot), "the snapshot is acked");
            cursor.rewind();
        }
        if done.get() && durable.map_or(0, |durable| durable + 1) == log.head() {
            return;
        }
        if link.queue.borrow().len() >= 32 || cursor.offset() >= log.head() {
            pause(5).await;
            continue;
        }
        match cursor.next().await {
            Ok(Some(entry)) => link
                .queue
                .borrow_mut()
                .push_back((boot, Message::Entry(entry.offset(), entry.to_vec()))),
            Err(Error::Trimmed { first }) => {
                let snapshot = first - 1;
                link.snapshots.set(link.snapshots.get() + 1);
                link.queue
                    .borrow_mut()
                    .push_back((boot, Message::Snapshot(snapshot)));
                installing = Some(snapshot);
            }
            other => panic!(
                "the leader reads {}: {:?}",
                cursor.offset(),
                other.map(|entry| entry.map(|entry| entry.offset()))
            ),
        }
    }
}

/// An applier subscribed to the leader's applied watch, beside its trimmer:
/// waits for the offset after the last it saw, at times racing a timer
/// that drops the wait. Each wake-up finds the watch moved past what it
/// waited for; `seen` is the last offset it saw.
async fn applier(mut applied: CommitSubscription, seen: Rc<Cell<Option<u64>>>) {
    use std::future::poll_fn;
    use std::pin::pin;
    use std::task::Poll;

    loop {
        let next = seen.get().map_or(0, |seen| seen + 1);
        let reached = {
            let mut wait = pin!(applied.wait(next));
            if compio_sim::rand::chance(0.5) {
                let mut timer = pin!(pause(20));
                poll_fn(|cx| {
                    if wait.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(true);
                    }
                    timer.as_mut().poll(cx).map(|()| false)
                })
                .await
            } else {
                wait.await;
                true
            }
        };
        if !reached {
            continue;
        }
        let now = applied.get().expect("a reached watch is set");
        assert!(now >= next, "woken for {next} with the watch at {now}");
        seen.set(Some(now));
    }
}

#[compio_sim::test]
async fn a_follower_that_loses_power_catches_up_by_rewinding() {
    replicate(Format::V2).await;
}

#[compio_sim::test]
async fn a_v1_follower_that_loses_power_catches_up_by_rewinding() {
    replicate(Format::V1).await;
}

async fn replicate(format: Format) {
    let link = Rc::new(Link::default());
    let follower_settings = Settings::draw();
    let host = machine::add("follower", machine::add_datacenter());
    {
        let link = link.clone();
        process::spawn_on(host, "follower", move || {
            follower(link.clone(), follower_settings, format)
        });
    }

    // The leader trims itself up to an applied offset that runs a little
    // behind its head, so a follower that falls behind is trimmed past.
    let applied = CommitWatch::new(None);
    let log = Settings::draw()
        .builder(Path::new("/leader"))
        .format(format)
        .commit_watch(&applied)
        .open()
        .await
        .expect("the leader's log opens");
    let stop = Rc::new(Cell::new(false));
    let done = Rc::new(Cell::new(false));
    let streaming = compio::runtime::spawn(leader(log.clone(), link.clone(), done.clone()));
    let appliers: Vec<_> = (0..compio_sim::rand::range(1..4))
        .map(|_| {
            let seen = Rc::new(Cell::new(None));
            let task = compio::runtime::spawn(applier(applied.subscribe(), seen.clone()));
            (task, seen)
        })
        .collect();
    let watched = applied.clone();
    let appending = {
        let appender = Appender::new(&log);
        let stop = stop.clone();
        let lag = compio_sim::rand::range(0..300);
        compio::runtime::spawn(async move {
            while !stop.get() {
                let offset = appender.append().await.expect("the leader appends").offset;
                if let Some(applied_offset) = offset.checked_sub(lag) {
                    applied.set(applied_offset);
                }
                pause(3).await;
            }
        })
    };

    for _ in 0..compio_sim::rand::range(2..6) {
        pause(400).await;
        machine::reboot(host);
    }
    pause(400).await;
    stop.set(true);
    appending.await.expect("the appender stops");
    for (task, seen) in appliers {
        while seen.get() != watched.get() {
            pause(10).await;
        }
        // Waiting past the last offset set: dropping the task drops the wait.
        drop(task);
    }
    done.set(true);
    streaming.await.expect("the leader streams to the end");
    // A last boot checks what the follower holds.
    let before_last = link.booted.get();
    machine::reboot(host);
    while link.checked.get() <= before_last {
        pause(10).await;
    }
    assert_eq!(
        link.durable.get().map(|durable| durable + 1),
        Some(log.head()),
        "the follower holds the leader's whole log after its last boot"
    );
    machine::kill(host);
    log.close().await.expect("the leader closes");
}
