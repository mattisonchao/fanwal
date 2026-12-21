//! A process that appends is killed at random moments and restarted; every
//! append it saw acknowledged must be there after each restart.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;

use compio_sim::process;

use common::{Appender, Settings, check_range, pause};

/// What the test keeps across the process's lives: the highest offset any
/// incarnation saw acknowledged, the number of the last boot, and the last
/// boot that finished its check.
#[derive(Default)]
struct Seen {
    acked: Cell<Option<u64>>,
    booted: Cell<u32>,
    checked: Cell<u32>,
}

/// One life of the process: open the log, check that every acknowledged
/// entry is there, then append from a few tasks until killed.
async fn life(seen: Rc<Seen>, settings: Settings) {
    let boot = seen.booted.get() + 1;
    seen.booted.set(boot);
    let log = settings
        .builder(Path::new("/wal"))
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
    check_range(&log, log.first_offset(), log.head()).await;
    seen.checked.set(boot);

    let appender = Appender::new(&log);
    let tasks = compio_sim::rand::range(1..5);
    for _ in 0..tasks {
        let appender = appender.clone();
        let seen = seen.clone();
        compio::runtime::spawn(async move {
            loop {
                let offset = appender.append().await.expect("appends succeed");
                if seen.acked.get().is_none_or(|acked| offset > acked) {
                    seen.acked.set(Some(offset));
                }
                pause(5).await;
            }
        })
        .detach();
    }
}

#[compio_sim::test]
async fn acknowledged_appends_survive_process_crashes() {
    let seen = Rc::new(Seen::default());
    let settings = Settings::draw();
    let server = {
        let seen = seen.clone();
        process::spawn("log", move || life(seen.clone(), settings))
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
