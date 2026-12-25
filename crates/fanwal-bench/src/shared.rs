//! Many logs on one thread, as a server with a log per shard runs them,
//! with one memory budget: one `Buffer` over `Permits` of it, shared by
//! every log, or split evenly into a buffer of each log's own. Each log has a writer and a cursor at its
//! tail; some logs also get a catch-up cursor halfway through, which reads
//! the log from its start and churns the cache.

use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use fanwal::{Buffer, Log, Permits};

use crate::args::Args;

/// `perf-shared --dir D --logs L --memory M --shared true|false
/// --entry-bytes N --batch B --seconds S --catch-up C`: prints the entries
/// appended, how long an entry took from its append to its tail cursor
/// (every 16th), and how fast the catch-up cursors read.
pub(crate) fn shared_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let mode = args.mode()?;
    let logs: usize = args.get("logs", 16)?;
    let memory: usize = args.get("memory", 16 << 20)?;
    let shared: bool = args.get("shared", true)?;
    let entry_bytes: usize = args.get::<usize>("entry-bytes", 1024)?.max(8);
    let batch: usize = args.get("batch", 32)?;
    let seconds: u64 = args.get("seconds", 5)?;
    let catch_up: usize = args.get("catch-up", 2)?;
    let segment_size: u64 = args.get("segment-size", 8 << 20)?;
    let run = dir.join(format!("shared-{}", std::process::id()));
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let permits = Permits::new(memory);
            let buffer = Buffer::new(&permits).map_err(|error| error.to_string())?;
            let mut opened = Vec::new();
            for at in 0..logs {
                let builder = Log::builder(run.join(at.to_string()))
                    .io_mode(mode)
                    .segment_size(segment_size)
                    .max_entry_size(entry_bytes.max(1024));
                let builder = if shared {
                    builder.buffer(&buffer)
                } else {
                    let own = Buffer::builder(&Permits::new(memory / logs))
                        .min(memory / logs)
                        .build()
                        .map_err(|error| error.to_string())?;
                    builder.buffer(&own)
                };
                opened.push(builder.open().await.map_err(|error| error.to_string())?);
            }
            let start = Instant::now();
            let deadline = start + Duration::from_secs(seconds);
            let appended = Rc::new(Cell::new(0_u64));
            let mut tails = Vec::new();
            let mut writers = Vec::new();
            for log in &opened {
                tails.push(compio::runtime::spawn(tail(log.clone(), start)));
                let log = log.clone();
                let appended = appended.clone();
                writers.push(compio::runtime::spawn(async move {
                    let mut entry = vec![0u8; entry_bytes];
                    while Instant::now() < deadline {
                        let nanos = u64::try_from(start.elapsed().as_nanos()).expect("short run");
                        entry[..8].copy_from_slice(&nanos.to_le_bytes());
                        let pending: Vec<_> = (0..batch).map(|_| log.append(log.next_offset(), &entry)).collect();
                        for append in pending {
                            append.await.map_err(|error| error.to_string())?;
                        }
                        appended.set(appended.get() + batch as u64);
                    }
                    Ok::<(), String>(())
                }));
            }
            compio::time::sleep(Duration::from_secs(seconds) / 2).await;
            let catch_start = Instant::now();
            let readers: Vec<_> = opened
                .iter()
                .take(catch_up)
                .map(|log| {
                    let log = log.clone();
                    compio::runtime::spawn(async move {
                        let mut cursor = log.cursor(0).map_err(|error| error.to_string())?;
                        let mut read = 0_u64;
                        while Instant::now() < deadline {
                            match cursor.next().await.map_err(|error| error.to_string())? {
                                Some(_) => read += 1,
                                None => break,
                            }
                        }
                        Ok::<u64, String>(read)
                    })
                })
                .collect();
            for writer in writers {
                writer.await.map_err(|_| "a writer panicked".to_owned())??;
            }
            let elapsed = start.elapsed();
            let mut caught = 0;
            for reader in readers {
                caught += reader.await.map_err(|_| "a reader panicked".to_owned())??;
            }
            let caught_seconds = catch_start.elapsed().as_secs_f64();
            let used = buffer.used();
            for log in opened {
                log.close().await.map_err(|error| error.to_string())?;
            }
            let mut delays = Vec::new();
            for task in tails {
                delays.extend(task.await.map_err(|_| "a reader panicked".to_owned())??);
            }
            delays.sort_unstable();
            let percentile = |p: f64| {
                delays
                    .get((p * (delays.len().saturating_sub(1)) as f64) as usize)
                    .map_or(0, Duration::as_micros)
            };
            println!(
                "logs={logs} shared={shared} memory={memory} entries={} entries_per_s={:.0} tail_p50_us={} tail_p99_us={} tail_p999_us={} catch_up_entries_per_s={:.0} cache_used={}",
                appended.get(),
                appended.get() as f64 / elapsed.as_secs_f64(),
                percentile(0.5),
                percentile(0.99),
                percentile(0.999),
                caught as f64 / caught_seconds,
                if shared { used } else { 0 },
            );
            let _ = std::fs::remove_dir_all(&run);
            Ok(())
        })
}

/// Follows `log` from its start until it closes, timing every 16th entry
/// from its append.
async fn tail(log: Log, start: Instant) -> Result<Vec<Duration>, String> {
    let mut cursor = log.cursor(0).map_err(|error| error.to_string())?;
    let mut delays = Vec::new();
    let mut seen = 0_u64;
    while let Some(entry) = cursor.next().await.map_err(|error| error.to_string())? {
        if seen.is_multiple_of(16) {
            let mut stamp = [0u8; 8];
            stamp.copy_from_slice(&entry[..8]);
            let appended = Duration::from_nanos(u64::from_le_bytes(stamp));
            delays.push(start.elapsed().saturating_sub(appended));
        }
        seen += 1;
    }
    Ok(delays)
}
