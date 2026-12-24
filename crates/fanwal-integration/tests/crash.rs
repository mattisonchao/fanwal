//! A process that appends is killed at random moments and restarted; every
//! append it saw acknowledged must be there after each restart. The log
//! writes V2, V1, or V1 and then V2 from a later boot on, and trims itself
//! up to the last acknowledged offset as it goes.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;

use compio_sim::process;
use fanwal::{CommitWatch, Format};

use common::{Appender, Settings, SimHooks, check_live, pause};

/// What the test keeps across the process's lives: the highest offset any
/// incarnation saw acknowledged, the number of the last boot, and the last
/// boot that finished its check.
#[derive(Default)]
struct Seen {
    acked: Cell<Option<u64>>,
    booted: Cell<u32>,
    checked: Cell<u32>,
}

/// The format each boot writes.
#[derive(Clone, Copy)]
enum Formats {
    V2,
    V1,
    /// V1 before the given boot, V2 from it on.
    V1ToV2(u32),
}

/// One life of the process: open the log, check that every acknowledged
/// entry is there, then append from a few tasks until killed.
async fn life(seen: Rc<Seen>, settings: Settings, formats: Formats) {
    let boot = seen.booted.get() + 1;
    seen.booted.set(boot);
    let format = match formats {
        Formats::V2 => Format::V2,
        Formats::V1 => Format::V1,
        Formats::V1ToV2(switch) if boot < switch => Format::V1,
        Formats::V1ToV2(_) => Format::V2,
    };
    // A damaged record past the last acknowledged entry is a write the
    // crash cut short: the log discards it only past the quorum commit
    // offset, the last acknowledged one here. The log also trims itself up
    // to it, with a hook that is slow and sometimes
    // fails, so crashes land in the middle of automatic trims.
    let quorum = CommitWatch::new(seen.acked.get());
    let applied = CommitWatch::new(seen.acked.get());
    let log = settings
        .builder(Path::new("/wal"))
        .format(format)
        .quorum_commit_watch(&quorum)
        .commit_watch(&applied)
        .hooks(SimHooks::new(&applied, 50, 0.2))
        .open()
        .await
        .expect("the log opens after a crash");
    if let Some(acked) = seen.acked.get() {
        assert!(
            log.head() > acked,
            "head {} is past the last acknowledged offset {acked}",
            log.head()
        );
    }
    check_live(&log).await;
    seen.checked.set(boot);

    let appender = Appender::new(&log);
    let tasks = compio_sim::rand::range(1..5);
    for _ in 0..tasks {
        let appender = appender.clone();
        let seen = seen.clone();
        let quorum = quorum.clone();
        let applied = applied.clone();
        compio::runtime::spawn(async move {
            loop {
                let offset = appender.append().await.expect("appends succeed").offset;
                if seen.acked.get().is_none_or(|acked| offset > acked) {
                    seen.acked.set(Some(offset));
                }
                quorum.set(offset);
                applied.set(offset);
                pause(5).await;
            }
        })
        .detach();
    }
}

/// Kills and restarts the process a few times, each boot writing `formats`.
async fn crash_and_restart(formats: Formats) {
    let seen = Rc::new(Seen::default());
    let settings = Settings::draw();
    let server = {
        let seen = seen.clone();
        process::spawn("log", move || life(seen.clone(), settings, formats))
    };
    let crashes = compio_sim::rand::range(2..6);
    let mut before_last = 0;
    for _ in 0..crashes {
        pause(400).await;
        before_last = seen.booted.get();
        process::restart(server);
    }
    // A restart can come before the previous boot ran at all, so wait for
    // whichever boot follows the last one.
    while seen.checked.get() <= before_last {
        pause(10).await;
    }
    process::kill(server);
    assert!(seen.acked.get().is_some(), "some appends were acknowledged");
}

#[compio_sim::test]
async fn acknowledged_appends_survive_process_crashes() {
    crash_and_restart(Formats::V2).await;
}

#[compio_sim::test]
async fn v1_acknowledged_appends_survive_process_crashes() {
    crash_and_restart(Formats::V1).await;
}

#[compio_sim::test]
async fn acknowledged_appends_survive_crashes_across_v1_to_v2() {
    let switch = u32::try_from(compio_sim::rand::range(2..4)).expect("small");
    crash_and_restart(Formats::V1ToV2(switch)).await;
}
