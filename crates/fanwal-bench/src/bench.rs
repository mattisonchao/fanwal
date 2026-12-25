use std::cell::RefCell;
use std::path::Path;
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use fanwal::{Buffer, IoMode, Log, Permits};

use crate::args::{Args, mode_name, parse_mode};
use crate::data::{percentile, run_dir};

/// What an append run measured.
struct AppendResult {
    entries: u64,
    seconds: f64,
    p50: u64,
    p99: u64,
    p999: u64,
}

pub(crate) fn append_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let appenders = args.get("appenders", 16usize)?;
    let size = args.get("size", 1024usize)?;
    let seconds = args.get("seconds", 3u64)?;
    let mode = args.mode()?;
    let result = run(|| append_run(&dir, mode, appenders, size, Duration::from_secs(seconds)))?;
    print_append_header();
    print_append_row(mode, appenders, size, &result);
    Ok(())
}

pub(crate) fn fanout_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let cursors = args.get("cursors", 8usize)?;
    let size = args.get("size", 1024usize)?;
    let seconds = args.get("seconds", 3u64)?;
    let memory = args.get("memory", 64usize << 20)?;
    let mode = args.mode()?;
    println!(
        "| mode | cursors | entry | appends/s | reads/s (all cursors) | slowest cursor behind |"
    );
    println!("|---|---|---|---|---|---|");
    run(|| {
        fanout_run(
            &dir,
            mode,
            cursors,
            size,
            memory,
            Duration::from_secs(seconds),
        )
    })
}

pub(crate) fn matrix_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let seconds = Duration::from_secs(args.get("seconds", 3u64)?);
    let modes = match args.get("modes", "direct,buffered".to_owned())?.as_str() {
        "" => Vec::new(),
        list => list
            .split(',')
            .map(parse_mode)
            .collect::<Result<Vec<_>, _>>()?,
    };
    print_append_header();
    for mode in &modes {
        for size in [64, 1024, 16 << 10, 64 << 10] {
            for appenders in [1, 4, 16, 64, 256] {
                let result = run(|| append_run(&dir, *mode, appenders, size, seconds))?;
                print_append_row(*mode, appenders, size, &result);
            }
        }
    }
    println!();
    println!(
        "| mode | cursors | entry | appends/s | reads/s (all cursors) | slowest cursor behind |"
    );
    println!("|---|---|---|---|---|---|");
    for mode in &modes {
        for cursors in [1, 8, 64] {
            run(|| fanout_run(&dir, *mode, cursors, 1024, 64 << 20, seconds))?;
        }
    }
    Ok(())
}

fn run<T>(job: impl AsyncFnOnce() -> Result<T, String>) -> Result<T, String> {
    let runtime = Runtime::new().map_err(|error| error.to_string())?;
    runtime.block_on(job())
}

fn print_append_header() {
    println!("| mode | appenders | entry | entries/s | MB/s | p50 µs | p99 µs | p99.9 µs |");
    println!("|---|---|---|---|---|---|---|---|");
}

fn print_append_row(mode: IoMode, appenders: usize, size: usize, result: &AppendResult) {
    #[allow(clippy::cast_precision_loss, reason = "a rate to print")]
    let rate = result.entries as f64 / result.seconds;
    #[allow(clippy::cast_precision_loss, reason = "a rate to print")]
    let megabytes = rate * size as f64 / 1e6;
    println!(
        "| {} | {appenders} | {size} B | {rate:.0} | {megabytes:.1} | {} | {} | {} |",
        mode_name(mode),
        result.p50,
        result.p99,
        result.p999
    );
}

async fn append_run(
    dir: &Path,
    mode: IoMode,
    appenders: usize,
    size: usize,
    duration: Duration,
) -> Result<AppendResult, String> {
    let path = run_dir(dir, "append");
    let log = Log::builder(&path)
        .io_mode(mode)
        .max_entry_size(size.max(1024))
        .open()
        .await
        .map_err(|error| error.to_string())?;
    let latencies = Rc::new(RefCell::new(Vec::new()));
    let start = Instant::now();
    let deadline = start + duration;
    let mut tasks = Vec::new();
    for _ in 0..appenders {
        let log = log.clone();
        let latencies = latencies.clone();
        tasks.push(compio::runtime::spawn(async move {
            let bytes = vec![7u8; size];
            let mut local = Vec::new();
            while Instant::now() < deadline {
                let sent = Instant::now();
                if log.append(log.next_offset(), &bytes).await.is_err() {
                    break;
                }
                local.push(u64::try_from(sent.elapsed().as_micros()).unwrap_or(u64::MAX));
            }
            latencies.borrow_mut().extend(local);
        }));
    }
    for task in tasks {
        task.await.map_err(|error| error.to_string())?;
    }
    let seconds = start.elapsed().as_secs_f64();
    log.delete().await.map_err(|error| error.to_string())?;
    let mut latencies = latencies.take();
    latencies.sort_unstable();
    Ok(AppendResult {
        entries: latencies.len() as u64,
        seconds,
        p50: percentile(&latencies, 50.0),
        p99: percentile(&latencies, 99.0),
        p999: percentile(&latencies, 99.9),
    })
}

async fn fanout_run(
    dir: &Path,
    mode: IoMode,
    cursors: usize,
    size: usize,
    memory: usize,
    duration: Duration,
) -> Result<(), String> {
    let path = run_dir(dir, "fanout");
    let log = Log::builder(&path)
        .io_mode(mode)
        .buffer(&Buffer::new(&Permits::new(memory)).map_err(|error| error.to_string())?)
        .max_entry_size(size.max(1024))
        .open()
        .await
        .map_err(|error| error.to_string())?;
    let start = Instant::now();
    let deadline = start + duration;
    let mut writers = Vec::new();
    // 64 appenders keep the writer busy.
    for _ in 0..64 {
        let log = log.clone();
        writers.push(compio::runtime::spawn(async move {
            let bytes = vec![7u8; size];
            let mut appended = 0u64;
            while Instant::now() < deadline {
                if log.append(log.next_offset(), &bytes).await.is_err() {
                    break;
                }
                appended += 1;
            }
            appended
        }));
    }
    let mut readers = Vec::new();
    for _ in 0..cursors {
        let mut cursor = log.cursor(0).map_err(|error| error.to_string())?;
        readers.push(compio::runtime::spawn(async move {
            let mut read = 0u64;
            while Instant::now() < deadline {
                match compio::time::timeout(Duration::from_millis(50), cursor.next()).await {
                    Ok(Ok(Some(entry))) => {
                        assert_eq!(entry.len(), size, "entry size");
                        read += 1;
                    }
                    Ok(Ok(None) | Err(_)) => break,
                    Err(_) => {}
                }
            }
            (read, cursor.offset())
        }));
    }
    let mut appended = 0;
    for writer in writers {
        appended += writer.await.map_err(|error| error.to_string())?;
    }
    let head = log.head();
    let mut read = 0;
    let mut slowest = head;
    for reader in readers {
        let (count, offset) = reader.await.map_err(|error| error.to_string())?;
        read += count;
        slowest = slowest.min(offset);
    }
    let seconds = start.elapsed().as_secs_f64();
    log.delete().await.map_err(|error| error.to_string())?;
    #[allow(clippy::cast_precision_loss, reason = "rates to print")]
    let (append_rate, read_rate) = (appended as f64 / seconds, read as f64 / seconds);
    println!(
        "| {} | {cursors} | {size} B | {append_rate:.0} | {read_rate:.0} | {} |",
        mode_name(mode),
        head - slowest
    );
    Ok(())
}
