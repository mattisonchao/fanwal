//! A caller that numbers its entries itself, as a replicated log does: it
//! keeps its own next offset, writes that offset into each entry's bytes,
//! and goes on appending without waiting for the appends before. Writes and
//! syncs fail at random (EIO, ENOSPC), so generations end while appends
//! that carry offsets of the old one keep coming: the log refuses them with
//! `OutOfOrder` instead of writing them at offsets that aren't theirs. The
//! power goes at random moments; after every reboot each entry sits at the
//! offset its bytes carry, and every acknowledged entry is there.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::collections::VecDeque;
use std::path::Path;
use std::rc::Rc;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use compio_sim::{machine, process};
use fanwal::{CommitWatch, Error, Format, Log};

use common::{Settings, check_live, pause};

const DIR: &str = "/wal";

/// What outlives each boot.
#[derive(Default)]
struct Seen {
    /// The highest offset acknowledged.
    acked: Cell<Option<u64>>,
    booted: Cell<u32>,
    checked: Cell<u32>,
    /// Appends refused for carrying an offset of an ended generation.
    refused: Cell<u64>,
}

/// Makes writes and syncs under the log's directory fail a few times, from
/// now on.
fn fail_some_writes() {
    let mut nth = 0;
    for _ in 0..compio_sim::rand::range(1..6) {
        nth += compio_sim::rand::range(1..30);
        let errno = if compio_sim::rand::chance(0.5) {
            libc::EIO
        } else {
            libc::ENOSPC
        };
        let kind = if compio_sim::rand::chance(0.7) {
            DiskOp::Write
        } else {
            DiskOp::DataSync
        };
        Disk::current().fail_at(nth, errno, OpFilter::any().under(DIR).kinds([kind]));
    }
}

/// Appends with the caller's own offsets, up to eight in flight, until the
/// power goes. When an append fails, the caller has heard of the failure:
/// it waits for the appends still in flight, which all fail too, and
/// numbers on from the log's next offset.
async fn append_with_own_offsets(log: Log, seen: Rc<Seen>, quorum: CommitWatch) {
    let mut next = log.next_offset();
    let mut in_flight = VecDeque::new();
    loop {
        if in_flight.len() < 8 && compio_sim::rand::chance(0.6) {
            in_flight.push_back((next, log.append(next, &common::entry(next))));
            next += 1;
            if compio_sim::rand::chance(0.3) {
                pause(2).await;
            }
            continue;
        }
        let Some((offset, append)) = in_flight.pop_front() else {
            pause(2).await;
            continue;
        };
        match append.await {
            Ok(meta) => {
                assert_eq!(meta.offset, offset, "an entry gets the offset it carried");
                seen.acked.set(Some(offset));
                quorum.set(offset);
            }
            Err(Error::WriteFailed(_) | Error::DiskFull | Error::OutOfOrder { .. }) => {
                for (offset, append) in in_flight.drain(..) {
                    match append.await {
                        Err(Error::OutOfOrder { .. }) => seen.refused.set(seen.refused.get() + 1),
                        Err(Error::WriteFailed(_) | Error::DiskFull) => {}
                        other => panic!(
                            "{offset}, made before the caller heard of a failure: {:?}",
                            other.map(|meta| meta.offset)
                        ),
                    }
                }
                next = log.next_offset();
                assert_eq!(next, log.head(), "the next offset is the head again");
                pause(20).await;
            }
            Err(other) => panic!("append {offset}: {other:?}"),
        }
    }
}

async fn life(seen: Rc<Seen>, settings: Settings, format: Format) {
    let boot = seen.booted.get() + 1;
    seen.booted.set(boot);
    // The failures set up by the boot before don't reach this one's open.
    Disk::current().stop_failing();
    // A torn write the power cut left starts past the last acknowledged
    // offset: the log drops it.
    let quorum = CommitWatch::new(seen.acked.get());
    let log = settings
        .builder(Path::new(DIR))
        .format(format)
        .quorum_commit_watch(&quorum)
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
    // Every entry's bytes start with the offset its append carried.
    check_live(&log).await;
    seen.checked.set(boot);
    fail_some_writes();
    compio::runtime::spawn(append_with_own_offsets(log, seen, quorum)).detach();
}

/// Cuts the power a few times, each boot writing `format`.
async fn lose_power(format: Format) {
    let seen = Rc::new(Seen::default());
    let settings = Settings::draw();
    let host = machine::add("log", machine::add_datacenter());
    {
        let seen = seen.clone();
        process::spawn_on(host, "log", move || life(seen.clone(), settings, format));
    }
    let losses = compio_sim::rand::range(2..6);
    let mut before_last = 0;
    for _ in 0..losses {
        pause(400).await;
        before_last = seen.booted.get();
        machine::reboot(host);
    }
    // A reboot can come before the previous boot ran at all, so wait for
    // whichever boot follows the last one.
    while seen.checked.get() <= before_last {
        pause(10).await;
    }
    machine::kill(host);
    assert!(seen.acked.get().is_some(), "some appends were acknowledged");
}

#[compio_sim::test]
async fn entries_stay_at_their_own_offsets_across_failed_writes_and_power_loss() {
    lose_power(Format::V2).await;
}

#[compio_sim::test]
async fn v1_entries_stay_at_their_own_offsets_across_failed_writes_and_power_loss() {
    lose_power(Format::V1).await;
}
