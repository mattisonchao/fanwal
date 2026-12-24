//! What a segment roll-over costs: the latency of the batches that cross a
//! segment boundary against the others (`perf-rollover`), and the file-system
//! steps a roll-over is made of, each timed alone (`perf-rollover-steps`).

use std::path::Path;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use fanwal::{Format, Log};
use fanwal_segment::{AnySegment, Segment, segment_path, spare_path, sync_dir, write_index_file};

use crate::args::Args;

/// `perf-rollover --dir D --format v1|v2 --entry-bytes N --batch B --seconds S
/// [--segment-size Z] [--recycle K] [--keep G] [--mode M]`: appends batches,
/// each made durable before the next, into small segments so that many
/// batches cross a segment boundary, and trims the log to its last G
/// segments as it goes (so V2 has spares to reuse when K > 0). Prints the
/// latency of the batches that crossed a boundary and of the others.
pub(crate) fn rollover_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let mode = args.mode()?;
    let format = match args.get("format", "v2".to_owned())?.as_str() {
        "v1" => Format::V1,
        "v2" => Format::V2,
        other => return Err(format!("--format: {other:?} is not v1 or v2")),
    };
    let entry_bytes: usize = args.get("entry-bytes", 1024)?;
    let batch: usize = args.get("batch", 32)?;
    let seconds: u64 = args.get("seconds", 5)?;
    let segment_size: u64 = args.get("segment-size", 4 << 20)?;
    let recycle: usize = args.get("recycle", 2)?;
    let keep: usize = args.get::<usize>("keep", 3)?.max(2);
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
                .recycle_segments(recycle)
                .max_entry_size(entry_bytes.max(1024))
                .open()
                .await
                .map_err(|error| error.to_string())?;
            let mut bases = segment_bases(&dir, format)?;
            let mut crossing = Vec::new();
            let mut others = Vec::new();
            let mut entries = 0u64;
            let start = Instant::now();
            let deadline = start + Duration::from_secs(seconds);
            while Instant::now() < deadline {
                let began = Instant::now();
                let pending: Vec<_> = (0..batch).map(|_| log.append(&entry)).collect();
                for append in pending {
                    append.await.map_err(|error| error.to_string())?;
                }
                let latency = began.elapsed();
                entries += batch as u64;
                // Untimed: which segments exist now, and trimming.
                let now = segment_bases(&dir, format)?;
                if now.last() > bases.last() {
                    crossing.push(latency);
                    if now.len() > keep {
                        log.trim(now[now.len() - keep])
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                } else {
                    others.push(latency);
                }
                bases = now;
            }
            let elapsed = start.elapsed();
            log.close().await.map_err(|error| error.to_string())?;
            println!(
                "entry_bytes={entry_bytes} batch={batch} entries={entries} bytes={} seconds={:.3} rollovers={} {} {}",
                entries * entry_bytes as u64,
                elapsed.as_secs_f64(),
                crossing.len(),
                summary("other", &mut others),
                summary("roll", &mut crossing),
            );
            Ok(())
        })
}

/// The base offsets of the log's segments in `dir`, in order (not spares).
pub(crate) fn segment_bases(dir: &Path, format: Format) -> Result<Vec<u64>, String> {
    let mut bases = Vec::new();
    for item in std::fs::read_dir(dir).map_err(|error| error.to_string())? {
        let name = item.map_err(|error| error.to_string())?.file_name();
        let Some(name) = name.to_str() else { continue };
        let digits = match format {
            Format::V1 => name.strip_suffix(".txnx"),
            _ => name.strip_suffix(".seg").filter(|stem| stem.len() == 20),
        };
        if let Some(base) = digits.and_then(|digits| digits.parse::<u64>().ok()) {
            bases.push(base);
        }
    }
    bases.sort_unstable();
    Ok(bases)
}

/// `<name>_p50_us=.. <name>_p99_us=.. <name>_p999_us=.. <name>_max_us=..`.
pub(crate) fn summary(name: &str, latencies: &mut [Duration]) -> String {
    latencies.sort_unstable();
    let percentile = |p: f64| {
        latencies
            .get((p * (latencies.len().saturating_sub(1)) as f64) as usize)
            .map_or(0, Duration::as_micros)
    };
    format!(
        "{name}_p50_us={} {name}_p99_us={} {name}_p999_us={} {name}_max_us={}",
        percentile(0.5),
        percentile(0.99),
        percentile(0.999),
        latencies.last().map_or(0, Duration::as_micros),
    )
}

/// `perf-rollover-steps --dir D [--segment-size Z] [--rounds R] [--mode M]`:
/// times, R times each, the file-system steps of a roll-over in the segment
/// layer: creating a new segment file (open, size, directory sync), reusing a
/// spare (rename, open, directory sync), a directory sync alone, writing a
/// V1 index, and the first durable 4 KiB write into a new (sparse) file
/// against one into a reused file. Prints the median and the maximum of each.
pub(crate) fn steps_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let mode = args.mode()?;
    let size: u64 = args.get("segment-size", 4 << 20)?;
    let rounds: u64 = args.get("rounds", 20)?;
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let error = |error: std::io::Error| error.to_string();
            let segment_error = |error: fanwal_segment::SegmentError| error.to_string();
            std::fs::create_dir_all(&dir).map_err(error)?;
            let direct = fanwal_segment::resolve_io_mode(&dir, mode)
                .await
                .map_err(segment_error)?;
            let page = vec![7u8; 4096];
            let mut steps: Vec<(&str, Vec<Duration>)> = [
                "create_new",
                "create_spare",
                "sync_dir",
                "write_index",
                "first_write_new",
                "first_write_spare",
            ]
            .into_iter()
            .map(|name| (name, Vec::new()))
            .collect();
            for round in 0..rounds {
                // A new file, sized but not written.
                let base = 2 * round + 1;
                let began = Instant::now();
                let mut fresh = AnySegment::create(
                    &dir,
                    &segment_path(&dir, base),
                    base,
                    size,
                    direct,
                    true,
                    None,
                )
                .await
                .map_err(segment_error)?;
                steps[0].1.push(began.elapsed());
                let began = Instant::now();
                fresh.append(&page, base).await.map_err(segment_error)?;
                steps[4].1.push(began.elapsed());
                // Fill it whole, then keep it as a spare for the next file.
                let chunk = vec![0u8; 1 << 20];
                while fresh.written() + chunk.len() as u64 <= size {
                    fresh.append(&chunk, base).await.map_err(segment_error)?;
                }
                fresh.close().await.map_err(segment_error)?;
                let spare = spare_path(&dir, base);
                compio::fs::rename(segment_path(&dir, base), &spare)
                    .await
                    .map_err(error)?;
                let began = Instant::now();
                let mut reused = AnySegment::create(
                    &dir,
                    &segment_path(&dir, base + 1),
                    base + 1,
                    size,
                    direct,
                    true,
                    Some(&spare),
                )
                .await
                .map_err(segment_error)?;
                steps[1].1.push(began.elapsed());
                let began = Instant::now();
                reused
                    .append(&page, base + 1)
                    .await
                    .map_err(segment_error)?;
                steps[5].1.push(began.elapsed());
                reused.close().await.map_err(segment_error)?;
                let began = Instant::now();
                sync_dir(&dir).await.map_err(error)?;
                steps[2].1.push(began.elapsed());
                // A V1 index of a 4 KiB-entry segment: four bytes per entry.
                let index = vec![0u8; usize::try_from(size / 4096 * 4).expect("small")];
                let began = Instant::now();
                write_index_file(&dir.join(format!("{base}.idxx")), index)
                    .await
                    .map_err(error)?;
                steps[3].1.push(began.elapsed());
                compio::fs::remove_file(segment_path(&dir, base + 1))
                    .await
                    .map_err(error)?;
                compio::fs::remove_file(dir.join(format!("{base}.idxx")))
                    .await
                    .map_err(error)?;
            }
            std::fs::remove_dir_all(&dir).map_err(error)?;
            let mut line = format!("direct={direct} segment_size={size} rounds={rounds}");
            for (name, times) in &mut steps {
                times.sort_unstable();
                line.push_str(&format!(
                    " {name}_p50_us={} {name}_max_us={}",
                    times[times.len() / 2].as_micros(),
                    times.last().map_or(0, Duration::as_micros),
                ));
            }
            println!("{line}");
            Ok(())
        })
}
