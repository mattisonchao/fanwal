use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use compio::runtime::Runtime;
use fanwal::Log;

use crate::args::{Args, mode_name};
use crate::data::{entry, is_entry, jitter, run_dir};

/// The size of every entry in the crash test.
const SIZE: usize = 200;

/// Runs `rounds` rounds of: start a child that appends and prints each
/// acknowledged offset, kill it with SIGKILL at a random moment, reopen the
/// log and check every acknowledged entry is there, intact.
pub(crate) fn crash_command(args: &Args) -> Result<(), String> {
    let dir = run_dir(&args.dir()?, "crash");
    let rounds = args.get("rounds", 10u32)?;
    let mode = args.mode()?;
    let exe = std::env::current_exe().map_err(|error| error.to_string())?;
    let mut total_acked = 0u64;
    for round in 1..=rounds {
        let mut child = Command::new(&exe)
            .args(["crash-child", "--dir"])
            .arg(&dir)
            .args(["--mode", mode_name(mode)])
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|error| error.to_string())?;
        let stdout = child.stdout.take().ok_or("the child's stdout")?;
        #[allow(
            clippy::disallowed_methods,
            reason = "reads the child's pipe while it runs; no compio runtime here"
        )]
        let reader = std::thread::spawn(move || {
            let mut acked = Vec::new();
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if let Ok(offset) = line.trim().parse::<u64>() {
                    acked.push(offset);
                }
            }
            acked
        });
        #[allow(
            clippy::disallowed_methods,
            reason = "waits before the kill; no compio runtime here"
        )]
        std::thread::sleep(Duration::from_millis(300 + jitter(1200)));
        child.kill().map_err(|error| error.to_string())?;
        child.wait().map_err(|error| error.to_string())?;
        let acked = reader.join().map_err(|_| "the reader thread panicked")?;
        if acked.is_empty() {
            return Err(format!(
                "round {round}: the child acknowledged nothing; see its error above"
            ));
        }
        let (head, checked) = Runtime::new()
            .map_err(|error| error.to_string())?
            .block_on(verify(&dir, mode, &acked))?;
        total_acked += acked.len() as u64;
        println!(
            "round {round}: {} acknowledged, head {head}, {checked} entries checked, none lost",
            acked.len()
        );
    }
    println!(
        "crash test ({}): {rounds} rounds, {total_acked} acknowledged appends, 0 lost",
        mode_name(mode)
    );
    std::fs::remove_dir_all(&dir).map_err(|error| error.to_string())?;
    Ok(())
}

/// Reopens the log and checks it: every acknowledged offset is below the
/// head, and every entry from the first offset to the head is intact.
async fn verify(dir: &Path, mode: fanwal::IoMode, acked: &[u64]) -> Result<(u64, u64), String> {
    let log = Log::builder(dir)
        .io_mode(mode)
        .open()
        .await
        .map_err(|error| format!("reopening: {error}"))?;
    let head = log.head();
    if let Some(lost) = acked.iter().find(|offset| **offset >= head) {
        return Err(format!(
            "offset {lost} was acknowledged but the head is {head}"
        ));
    }
    let mut cursor = log
        .cursor(log.first_offset())
        .map_err(|error| error.to_string())?;
    let mut checked = 0;
    while cursor.offset() < head {
        let read = cursor
            .next()
            .await
            .map_err(|error| format!("reading {}: {error}", cursor.offset()))?
            .ok_or("the log ended early")?;
        if !is_entry(read.offset(), &read) {
            return Err(format!("entry {} is damaged", read.offset()));
        }
        checked += 1;
    }
    drop(cursor);
    log.close().await.map_err(|error| error.to_string())?;
    Ok((head, checked))
}

/// The child: appends from 32 tasks until killed, printing each
/// acknowledged offset.
pub(crate) fn child_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let mode = args.mode()?;
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let log = Log::builder(&dir)
                .io_mode(mode)
                .segment_size(4 << 20)
                .max_entry_size(4 << 10)
                .open()
                .await
                .map_err(|error| error.to_string())?;
            let mut tasks = Vec::new();
            for _ in 0..32 {
                let log = log.clone();
                tasks.push(compio::runtime::spawn(async move {
                    loop {
                        // Only this process appends, so the next offset is
                        // the one this append gets.
                        let offset = {
                            let append = log.append(&entry(next_offset(&log), SIZE));
                            append.await
                        };
                        let Ok(appended) = offset else { break };
                        let offset = appended.offset;
                        let mut out = std::io::stdout().lock();
                        if writeln!(out, "{offset}")
                            .and_then(|()| out.flush())
                            .is_err()
                        {
                            break;
                        }
                    }
                }));
            }
            for task in tasks {
                let _ = task.await;
            }
            Ok(())
        })
}

/// The offset the next append gets, kept per process.
fn next_offset(log: &Log) -> u64 {
    thread_local! {
        static NEXT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    }
    NEXT.with(|next| {
        let offset = next.get().unwrap_or_else(|| log.head());
        next.set(Some(offset + 1));
        offset
    })
}
