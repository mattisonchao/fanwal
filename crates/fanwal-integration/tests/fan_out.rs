//! Many cursors, fast and slow, opened at random times and places, read
//! while the log is appended to, rolled over and trimmed, with a cache much
//! smaller than the data. Each must read every entry from where it started,
//! in order, with the right bytes, or be told it was trimmed.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::cell::Cell;
use std::path::Path;
use std::rc::Rc;

use fanwal::Error;

use common::{Appender, Settings, entry, pause};

#[compio_sim::test]
async fn cursors_read_every_entry_while_the_log_grows() {
    let log = Settings::draw()
        .builder(Path::new("/wal"))
        .open()
        .await
        .expect("opens");
    let total = compio_sim::rand::range(300..1500);
    let appender = Appender::new(&log);
    let done = Rc::new(Cell::new(false));

    let writer = {
        let log = log.clone();
        let done = done.clone();
        compio::runtime::spawn(async move {
            for _ in 0..total {
                // Several appends in flight, so they batch.
                let pending: Vec<_> = (0..compio_sim::rand::range(1..8))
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
                if log.head() >= total {
                    break;
                }
            }
            done.set(true);
        })
    };

    let mut readers = Vec::new();
    for _ in 0..compio_sim::rand::range(1..9) {
        pause(50).await;
        let log = log.clone();
        let from = compio_sim::rand::range(log.first_offset()..log.head() + 1);
        let slow = compio_sim::rand::chance(0.3);
        readers.push(compio::runtime::spawn(async move {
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
                    // A trim passed it; carry on from the new first offset.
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
        }));
    }

    writer.await.expect("the writer finishes");
    for reader in readers {
        reader.await.expect("a reader finishes");
    }
    assert!(done.get());
    log.close().await.expect("closes");
}
