//! fanwal's getting-started example: one writer, two cursors, a truncate and
//! a reopen, then a log that trims itself up to a commit offset. Run it with
//! `cargo run -p skill-getting-started`.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use fanwal::{Commit, Error, Log};

/// The application's side of trimming: how far it has applied the log.
struct Applied {
    offset: Rc<Cell<Option<u64>>>,
}

impl Commit for Applied {
    async fn commit_offset(&self) -> Option<u64> {
        self.offset.get()
    }

    async fn before_trim(&self, offset: u64) -> std::io::Result<()> {
        // Make what applying the entries up to `offset` did durable (flush
        // a database, say) before they leave the log.
        println!("before_trim: entries up to {offset} leave the log");
        Ok(())
    }
}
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

    // Appends are copied at once and resolve when durable. Started together,
    // they share one write.
    let first = log.append(b"first");
    let second = log.append(b"second");
    let third = log.append(b"third");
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

    log.delete().await?;

    // With a `Commit`, the log trims itself each time a segment is sealed:
    // the sealed segments wholly at or below the commit offset go. Small
    // segments here, so that a few hundred entries seal some.
    let applied = Rc::new(Cell::new(None));
    let log = Log::builder(dir.with_extension("trimmed"))
        .segment_size(64 << 10)
        .max_entry_size(1 << 10)
        .commit(Applied {
            offset: applied.clone(),
        })
        .open()
        .await?;
    let entry = [7; 1000];
    for _ in 0..300 {
        let offset = log.append(&entry).await?.offset;
        applied.set(Some(offset));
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
