//! fanwal's getting-started example: one writer, two cursors, a truncate and
//! a reopen, a follower's cursor that acks and rewinds, a reset in place
//! after a snapshot, then a log that trims itself up to its applied offset.
//! Run it with `cargo run -p skill-getting-started`.

use std::time::Duration;

use fanwal::{CommitWatch, Error, Log};

#[compio::main]
async fn main() -> Result<(), Error> {
    let dir = std::env::temp_dir().join(format!("fanwal-getting-started-{}", std::process::id()));
    let buffer = fanwal::Buffer::new(&fanwal::Permits::new(16 << 20))?;
    let log = Log::builder(&dir).buffer(&buffer).open().await?;

    // A cursor at the head waits for appends.
    let mut tail = log.cursor(log.head())?;
    let reader = compio::runtime::spawn(async move {
        let mut seen = 0;
        while let Some(entry) = tail.next().await? {
            println!(
                "tail: entry {} = {:?}",
                entry.offset(),
                String::from_utf8_lossy(&entry)
            );
            seen += 1;
            if seen == 3 {
                break;
            }
        }
        Ok::<_, Error>(())
    });

    // Each append carries its offset, the log's next one. Appends are
    // copied at once and resolve when durable. Started together, they share
    // one write.
    let first = log.append(log.next_offset(), b"first");
    let second = log.append(log.next_offset(), b"second");
    let third = log.append(log.next_offset(), b"third");
    println!(
        "durable at {}, {}, {}",
        first.await?.offset,
        second.await?.offset,
        third.await?.offset
    );
    reader.await.expect("the reader task")?;

    // Any number of cursors, at any offset.
    let mut from_start = log.cursor(log.first_offset())?;
    let entry = from_start.next().await?.expect("an entry");
    println!("from the start: {:?}", String::from_utf8_lossy(&entry));

    // Drop the last entry, then close and reopen: everything durable is back.
    log.truncate(2).await?;
    compio::time::sleep(Duration::from_millis(1)).await;
    log.close().await?;
    let log = Log::builder(&dir).open().await?;
    println!(
        "reopened: first {}, head {}",
        log.first_offset(),
        log.head()
    );

    // A follower's cursor: ack what the follower made durable, and when the
    // stream breaks, rewind to just after the ack and send again.
    let mut follower = log.cursor(log.first_offset())?;
    while follower.offset() < log.head() {
        follower.next().await?;
    }
    follower.ack(0);
    follower.rewind();
    let again = follower.next().await?.expect("an entry");
    println!("rewound: entry {} again", again.offset());

    // A snapshot up to 99 installed: the log goes on at 100, empty, every
    // handle still valid; in V1 the next entry chains from the CRC given.
    let handle = log.clone();
    handle.reset(100, 0).await?;
    let next = log.append(log.next_offset(), b"after the snapshot").await?;
    println!(
        "reset: first {}, the next entry at {}",
        log.first_offset(),
        next.offset
    );

    log.delete().await?;

    // With an applied watch, the log trims itself: the sealed segments
    // wholly at or below the applied offset go. Small segments here, so
    // that a few hundred entries seal some.
    let applied = CommitWatch::new(None);
    let log = Log::builder(dir.with_extension("trimmed"))
        .segment_size(64 << 10)
        .max_entry_size(1 << 10)
        .commit_watch(&applied)
        .open()
        .await?;
    let entry = [7; 1000];
    for _ in 0..300 {
        let offset = log.append(log.next_offset(), &entry).await?.offset;
        applied.set(offset);
    }
    // The trim runs beside the writer; give it a moment.
    compio::time::sleep(Duration::from_millis(50)).await;
    println!(
        "trimmed itself: first {}, head {}",
        log.first_offset(),
        log.head()
    );
    log.delete().await
}
