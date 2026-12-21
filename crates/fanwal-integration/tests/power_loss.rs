//! A machine that appends loses power at random moments and reboots; with
//! `sync` on, every append it saw acknowledged must be there after each
//! reboot.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;

use compio_sim::{machine, process};

use common::{Appender, Settings, check_range, pause};

#[derive(Default)]
struct Seen {
    acked: Cell<Option<u64>>,
    booted: Cell<u32>,
    checked: Cell<u32>,
}

async fn life(seen: Rc<Seen>, settings: Settings) {
    let boot = seen.booted.get() + 1;
    seen.booted.set(boot);
    let log = settings
        .builder(Path::new("/wal"))
        .sync(true)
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
    check_range(&log, log.first_offset(), log.head()).await;
    seen.checked.set(boot);

    let appender = Appender::new(&log);
    for _ in 0..compio_sim::rand::range(1..5) {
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
#[ignore = "compio-sim 0.4.0 doesn't model O_DSYNC (compio-sim#84); fixed in 0.4.2"]
async fn acknowledged_appends_survive_power_loss() {
    let seen = Rc::new(Seen::default());
    let settings = Settings::draw();
    let host = machine::add("log", machine::add_datacenter());
    {
        let seen = seen.clone();
        process::spawn_on(host, "log", move || life(seen.clone(), settings));
    }
    let losses = compio_sim::rand::range(2..6);
    let mut before_last = 0;
    for _ in 0..losses {
        pause(400).await;
        before_last = seen.booted.get();
        machine::reboot(host);
    }
    // A restart can come before the previous boot ran at all, so wait for
    // whichever boot follows the last one.
    while seen.checked.get() <= before_last {
        pause(10).await;
    }
    machine::kill(host);
    assert!(seen.acked.get().is_some(), "some appends were acknowledged");
}
