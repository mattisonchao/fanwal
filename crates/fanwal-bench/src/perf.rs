//! Appends batches, each made durable before the next, and reports
//! throughput and batch latency: the workload `scripts/interop/perf.sh` also
//! runs on the Go WAL, so the two formats and the Go WAL can be compared.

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
                let pending: Vec<_> = (0..batch).map(|_| log.append(&entry)).collect();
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
