//! Appends batches, each made durable before the next, and reports
//! throughput and batch latency: the workload `scripts/interop/perf.sh` also
//! runs on the Go WAL, so the two formats and the Go WAL can be compared.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use fanwal::{Format, Log};

use crate::args::Args;

/// `perf --dir D --format v1|v2 --entry-bytes N --batch B --seconds S
/// [--segment-size Z] [--mode M]`: prints one line in the same form as the
/// Go harness's `bench`.
pub(crate) fn perf_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let mode = args.mode()?;
    let format = match args.get("format", "v2".to_owned())?.as_str() {
        "v1" => Format::V1,
        "v2" => Format::V2,
        other => return Err(format!("--format: {other:?} is not v1 or v2")),
    };
    let entry_bytes: usize = args.get("entry-bytes", 1024)?;
    let batch: usize = args.get("batch", 1)?;
    let seconds: u64 = args.get("seconds", 5)?;
    let segment_size: u64 = args.get("segment-size", 64 << 20)?;
    let entry: Vec<u8> = (0..entry_bytes)
        .map(|i| u8::try_from(i % 251).expect("below 251"))
        .collect();
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let log = Log::builder(&dir)
                .format(format)
                .io_mode(mode)
                .segment_size(segment_size)
                .max_entry_size(entry_bytes.max(1024))
                .open()
                .await
                .map_err(|error| error.to_string())?;
            let mut latencies = Vec::new();
            let mut entries = 0u64;
            let start = Instant::now();
            let deadline = start + Duration::from_secs(seconds);
            while Instant::now() < deadline {
                let began = Instant::now();
                let pending: Vec<_> = (0..batch).map(|_| log.append(log.next_offset(), &entry)).collect();
                for append in pending {
                    append.await.map_err(|error| error.to_string())?;
                }
                entries += batch as u64;
                latencies.push(began.elapsed());
            }
            let elapsed = start.elapsed();
            log.close().await.map_err(|error| error.to_string())?;
            latencies.sort_unstable();
            let percentile = |p: f64| {
                // A rank, rounded down; the vector is never empty.
                let rank = (p * (latencies.len() - 1) as f64) as usize;
                latencies[rank].as_micros()
            };
            println!(
                "entry_bytes={entry_bytes} entries={entries} bytes={} seconds={:.3} p50_us={} p99_us={} p999_us={}",
                entries * entry_bytes as u64,
                elapsed.as_secs_f64(),
                percentile(0.5),
                percentile(0.99),
                percentile(0.999),
            );
            Ok(())
        })
}

/// The log options the read workloads share.
fn perf_args(args: &Args) -> Result<(std::path::PathBuf, fanwal::IoMode, Format, u64), String> {
    let format = match args.get("format", "v2".to_owned())?.as_str() {
        "v1" => Format::V1,
        "v2" => Format::V2,
        other => return Err(format!("--format: {other:?} is not v1 or v2")),
    };
    Ok((
        args.dir()?,
        args.mode()?,
        format,
        args.get("segment-size", 64 << 20)?,
    ))
}

async fn open_log(
    dir: &std::path::Path,
    mode: fanwal::IoMode,
    format: Format,
    segment_size: u64,
    max_entry: usize,
) -> Result<Log, String> {
    Log::builder(dir)
        .format(format)
        .io_mode(mode)
        .segment_size(segment_size)
        .max_entry_size(max_entry.max(1024))
        .open()
        .await
        .map_err(|error| error.to_string())
}

/// `perf-fill --dir D --format F --entry-bytes N --total-mb M`: writes about
/// M MB in durable batches of 256 and closes the log.
pub(crate) fn fill_command(args: &Args) -> Result<(), String> {
    let (dir, mode, format, segment_size) = perf_args(args)?;
    let entry_bytes: usize = args.get("entry-bytes", 1024)?;
    let total = args.get::<u64>("total-mb", 256)? << 20;
    let entry: Vec<u8> = (0..entry_bytes)
        .map(|i| u8::try_from(i % 251).expect("below 251"))
        .collect();
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let log = open_log(&dir, mode, format, segment_size, entry_bytes).await?;
            let mut written = 0u64;
            while written < total {
                let pending: Vec<_> = (0..256)
                    .map(|_| log.append(log.next_offset(), &entry))
                    .collect();
                for append in pending {
                    append.await.map_err(|error| error.to_string())?;
                }
                written += 256 * entry_bytes as u64;
            }
            log.close().await.map_err(|error| error.to_string())
        })
}

/// `perf-read --dir D --format F --readers R`: opens the log and reads it
/// whole with R cursors at once, each from the first entry; prints the
/// entries and bytes all of them read and the time it took.
pub(crate) fn read_command(args: &Args) -> Result<(), String> {
    let (dir, mode, format, segment_size) = perf_args(args)?;
    let readers: usize = args.get("readers", 1)?;
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let log = open_log(&dir, mode, format, segment_size, 1 << 20).await?;
            let (first, head) = (log.first_offset(), log.head());
            let start = Instant::now();
            let tasks: Vec<_> = (0..readers)
                .map(|_| {
                    let log = log.clone();
                    compio::runtime::spawn(async move {
                        let mut cursor = log.cursor(first).map_err(|error| error.to_string())?;
                        let mut bytes = 0u64;
                        for _ in first..head {
                            let entry = cursor
                                .next()
                                .await
                                .map_err(|error| error.to_string())?
                                .ok_or("the log closed")?;
                            bytes += entry.len() as u64;
                        }
                        Ok::<u64, String>(bytes)
                    })
                })
                .collect();
            let mut bytes = 0u64;
            for task in tasks {
                bytes += task.await.map_err(|_| "a reader panicked".to_owned())??;
            }
            let elapsed = start.elapsed();
            println!(
                "entries={} bytes={bytes} seconds={:.3}",
                (head - first) * readers as u64,
                elapsed.as_secs_f64()
            );
            log.close().await.map_err(|error| error.to_string())
        })
}

/// The tail readers time the entries whose offset is a multiple of it.
const SAMPLE_EVERY: u64 = 16;

/// `perf-tail --dir D --format F --entry-bytes N --batch B --seconds S
/// --readers R`: appends durable batches for S seconds while R cursors
/// follow the head, and prints the writer's throughput and how long an
/// entry took from its append to each cursor, timed on every 16th entry.
pub(crate) fn tail_command(args: &Args) -> Result<(), String> {
    let (dir, mode, format, segment_size) = perf_args(args)?;
    let entry_bytes: usize = args.get::<usize>("entry-bytes", 1024)?.max(8);
    let batch: usize = args.get("batch", 32)?;
    let seconds: u64 = args.get("seconds", 5)?;
    let readers: usize = args.get("readers", 1)?;
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let log = open_log(&dir, mode, format, segment_size, entry_bytes).await?;
            let start = Instant::now();
            let seen: Vec<std::rc::Rc<std::cell::Cell<u64>>> = (0..readers)
                .map(|_| std::rc::Rc::new(std::cell::Cell::new(0)))
                .collect();
            let tasks: Vec<_> = seen
                .iter()
                .map(|seen| {
                    let log = log.clone();
                    let seen = seen.clone();
                    compio::runtime::spawn(async move {
                        let mut cursor = log.cursor(0).map_err(|error| error.to_string())?;
                        let mut delays = Vec::new();
                        // Ends when the log closes.
                        while let Some(entry) =
                            cursor.next().await.map_err(|error| error.to_string())?
                        {
                            // Every 16th entry, so the clock reads don't
                            // weigh on the run; the Go harness does the same.
                            if entry.offset() % SAMPLE_EVERY == 0 {
                                let mut stamp = [0u8; 8];
                                stamp.copy_from_slice(&entry[..8]);
                                let appended = Duration::from_nanos(u64::from_le_bytes(stamp));
                                delays.push(start.elapsed().saturating_sub(appended));
                            }
                            seen.set(seen.get() + 1);
                        }
                        Ok::<Vec<Duration>, String>(delays)
                    })
                })
                .collect();
            let mut entry = vec![0u8; entry_bytes];
            let mut next = 0u64;
            let deadline = start + Duration::from_secs(seconds);
            while Instant::now() < deadline {
                let mut pending = Vec::with_capacity(batch);
                // One stamp for the batch: its entries are appended together.
                let nanos = u64::try_from(start.elapsed().as_nanos()).expect("short run");
                entry[..8].copy_from_slice(&nanos.to_le_bytes());
                for _ in 0..batch {
                    pending.push(log.append(log.next_offset(), &entry));
                }
                for append in pending {
                    append.await.map_err(|error| error.to_string())?;
                }
                next += batch as u64;
            }
            let elapsed = start.elapsed();
            // Let the cursors reach the head, then close: waiting cursors end.
            let wait_until = Instant::now() + Duration::from_secs(10);
            while seen.iter().any(|seen| seen.get() < next) && Instant::now() < wait_until {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            log.close().await.map_err(|error| error.to_string())?;
            let mut all = Vec::new();
            for task in tasks {
                all.extend(task.await.map_err(|_| "a reader panicked".to_owned())??);
            }
            all.sort_unstable();
            let percentile = |p: f64| {
                all.get((p * (all.len().saturating_sub(1)) as f64) as usize)
                    .map_or(0, Duration::as_micros)
            };
            println!(
                "entry_bytes={entry_bytes} entries={next} bytes={} seconds={:.3} delivered={} p50_us={} p99_us={} p999_us={}",
                next * entry_bytes as u64,
                elapsed.as_secs_f64(),
                seen.iter().map(|seen| seen.get()).sum::<u64>(),
                percentile(0.5),
                percentile(0.99),
                percentile(0.999),
            );
            Ok(())
        })
}

/// `perf-stream --dir D --format F --entry-bytes N --window W --seconds S`:
/// appends without stopping for S seconds, at most W entries not yet
/// durable; the log's writer makes each group durable while the next one
/// gathers. Prints the entries made durable in the time and how long an
/// entry took from its append to durable, timed on every 16th entry: the
/// workload of the Go harness's `stream`.
pub(crate) fn stream_command(args: &Args) -> Result<(), String> {
    let (dir, mode, format, segment_size) = perf_args(args)?;
    let entry_bytes: usize = args.get("entry-bytes", 1024)?;
    let window: u64 = args.get("window", 4096)?;
    let seconds: u64 = args.get("seconds", 5)?;
    let entry: Vec<u8> = (0..entry_bytes)
        .map(|i| u8::try_from(i % 251).expect("below 251"))
        .collect();
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let log = open_log(&dir, mode, format, segment_size, entry_bytes).await?;
            // The sampled entries not yet durable: offset, append time and
            // the append, which resolves when the entry is durable.
            let mut sampled: VecDeque<(u64, Instant, fanwal::Append)> = VecDeque::new();
            let mut latencies = Vec::new();
            let mut next = 0u64;
            let start = Instant::now();
            let deadline = start + Duration::from_secs(seconds);
            while !next.is_multiple_of(64) || Instant::now() < deadline {
                while next - log.head() >= window {
                    let (_, began, append) = sampled.pop_front().ok_or("a full window")?;
                    append.await.map_err(|error| error.to_string())?;
                    latencies.push(began.elapsed());
                }
                // Appending doesn't wait; dropping the future doesn't cancel.
                let append = log.append(log.next_offset(), &entry);
                if next.is_multiple_of(SAMPLE_EVERY) {
                    sampled.push_back((next, Instant::now(), append));
                }
                next += 1;
                // Lets the writer take what gathered, then go on appending
                // while it writes.
                yield_now().await;
                let head = log.head();
                while sampled.front().is_some_and(|(offset, ..)| *offset < head) {
                    let (_, began, _) = sampled.pop_front().expect("a front");
                    latencies.push(began.elapsed());
                }
            }
            let elapsed = start.elapsed();
            let durable = log.head();
            log.close().await.map_err(|error| error.to_string())?;
            latencies.sort_unstable();
            let percentile = |p: f64| {
                latencies
                    .get((p * (latencies.len().saturating_sub(1)) as f64) as usize)
                    .map_or(0, Duration::as_micros)
            };
            println!(
                "entry_bytes={entry_bytes} entries={durable} bytes={} seconds={:.3} p50_us={} p99_us={} p999_us={}",
                durable * entry_bytes as u64,
                elapsed.as_secs_f64(),
                percentile(0.5),
                percentile(0.99),
                percentile(0.999),
            );
            Ok(())
        })
}

/// Yields to the other tasks once.
async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}
