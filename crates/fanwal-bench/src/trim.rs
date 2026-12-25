//! What an automatic trim costs the writer: the latency of append batches
//! while the trimmer has the writer remove segments, against the others
//! (`perf-trim`).

use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use fanwal::{CommitWatch, Log};

use crate::args::Args;
use crate::rollover::{segment_bases, summary};

/// `perf-trim --dir D --entry-bytes N --batch B --rounds R [--fill F]
/// [--segment-size Z] [--recycle K] [--mode M]`: appends batches, each made
/// durable before the next, until F segments are sealed, then moves the
/// applied watch to the head so the trimmer removes them while the batches
/// go on; R rounds. Prints the latency of the batches made while segments
/// were being removed (`trim`) and of the others.
pub(crate) fn trim_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let mode = args.mode()?;
    let entry_bytes: usize = args.get("entry-bytes", 1024)?;
    let batch: usize = args.get("batch", 32)?;
    let rounds: usize = args.get("rounds", 10)?;
    let fill: usize = args.get::<usize>("fill", 8)?.max(1);
    let segment_size: u64 = args.get("segment-size", 4 << 20)?;
    let recycle: usize = args.get("recycle", 0)?;
    let entry: Vec<u8> = (0..entry_bytes)
        .map(|i| u8::try_from(i % 251).expect("below 251"))
        .collect();
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let applied = CommitWatch::new(None);
            let log = Log::builder(&dir)
                .io_mode(mode)
                .segment_size(segment_size)
                .recycle_segments(recycle)
                .max_entry_size(entry_bytes.max(1024))
                .commit_watch(&applied)
                .open()
                .await
                .map_err(|error| error.to_string())?;
            let format = fanwal::Format::V2;
            let mut trimming = Vec::new();
            let mut others = Vec::new();
            let mut removed = 0;
            let start = Instant::now();
            for _ in 0..rounds {
                // Seal `fill` segments, none applied.
                while segment_bases(&dir, format)?.len() <= fill {
                    let latency = append_batch(&log, &entry, batch).await?;
                    others.push(latency);
                }
                let before = segment_bases(&dir, format)?.len();
                applied.set(log.head() - 1);
                // The batches made until the trim is done.
                loop {
                    let latency = append_batch(&log, &entry, batch).await?;
                    trimming.push(latency);
                    if segment_bases(&dir, format)?.len() <= 1 {
                        break;
                    }
                }
                removed += before - 1;
            }
            let elapsed = start.elapsed();
            log.close().await.map_err(|error| error.to_string())?;
            println!(
                "entry_bytes={entry_bytes} batch={batch} rounds={rounds} removed={removed} seconds={:.3} {} {}",
                elapsed.as_secs_f64(),
                summary("other", &mut others),
                summary("trim", &mut trimming),
            );
            Ok(())
        })
}

/// Appends `batch` copies of `entry` and waits for the last: the batch's
/// latency.
async fn append_batch(log: &Log, entry: &[u8], batch: usize) -> Result<Duration, String> {
    let began = Instant::now();
    let pending: Vec<_> = (0..batch)
        .map(|_| log.append(log.next_offset(), entry))
        .collect();
    for append in pending {
        append.await.map_err(|error| error.to_string())?;
    }
    Ok(began.elapsed())
}
