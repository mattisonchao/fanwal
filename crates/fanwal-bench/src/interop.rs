//! Runs a plan on a V1 log and dumps a V1 log, for comparing fanwal with
//! another V1 writer (`scripts/interop/run.sh`).

use std::fmt::Write as _;
use std::path::Path;

use compio::runtime::Runtime;
use fanwal::{Format, IoMode, Log};

use crate::args::Args;

/// `interop-write --dir D --plan P --segment-size S [--mode M]`: runs the
/// plan's lines (`append <hex>`, `truncate <head>`, `trim <before>`,
/// `reset <offset> <crc in hex>`, `reopen`, `close`) on a V1 log in D.
pub(crate) fn write_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let mode = args.mode()?;
    let size: u64 = args.get("segment-size", 64 << 20)?;
    let plan_path: String = args.get("plan", String::new())?;
    let plan =
        std::fs::read_to_string(&plan_path).map_err(|error| format!("{plan_path}: {error}"))?;
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let mut log = open(&dir, mode, size).await?;
            let mut appends: Vec<fanwal::Append> = Vec::new();
            for line in plan.lines() {
                let (op, arg) = line.split_once(' ').unwrap_or((line, ""));
                if op != "append" {
                    for append in appends.drain(..) {
                        append.await.map_err(|error| format!("append: {error}"))?;
                    }
                }
                let number = || {
                    arg.parse::<u64>()
                        .map_err(|_| format!("{op}: can't parse {arg:?}"))
                };
                match op {
                    "append" => appends.push(log.append(log.next_offset(), &from_hex(arg)?)),
                    "truncate" => log
                        .truncate(number()?)
                        .await
                        .map_err(|error| error.to_string())?,
                    "reset" => {
                        let (offset, crc) = arg
                            .split_once(' ')
                            .ok_or_else(|| format!("reset: can't parse {arg:?}"))?;
                        let offset = offset
                            .parse::<u64>()
                            .map_err(|_| format!("reset: can't parse {offset:?}"))?;
                        let crc = u32::from_str_radix(crc, 16)
                            .map_err(|_| format!("reset: can't parse {crc:?}"))?;
                        log.reset(offset, crc)
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    "trim" => log
                        .trim(number()?)
                        .await
                        .map_err(|error| error.to_string())?,
                    "reopen" => {
                        log.close().await.map_err(|error| error.to_string())?;
                        log = open(&dir, mode, size).await?;
                    }
                    "close" => return log.close().await.map_err(|error| error.to_string()),
                    other => return Err(format!("unknown operation {other:?}")),
                }
            }
            for append in appends {
                append.await.map_err(|error| format!("append: {error}"))?;
            }
            log.close().await.map_err(|error| error.to_string())
        })
}

/// `interop-dump --dir D --segment-size S [--mode M]`: prints each entry of
/// the V1 log in D as `<offset> <crc, 8 hex digits> <bytes in hex>`.
pub(crate) fn dump_command(args: &Args) -> Result<(), String> {
    let dir = args.dir()?;
    let mode = args.mode()?;
    let size: u64 = args.get("segment-size", 64 << 20)?;
    Runtime::new()
        .map_err(|error| error.to_string())?
        .block_on(async move {
            let log = open(&dir, mode, size).await?;
            let mut cursor = log
                .cursor(log.first_offset())
                .map_err(|error| error.to_string())?;
            let mut out = String::new();
            for _ in log.first_offset()..log.head() {
                let entry = cursor
                    .next()
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or("the log closed")?;
                // The Go WAL reports 0 for an entry of its format before V1,
                // which has no CRC.
                let crc = entry.meta().checksum.unwrap_or(0);
                writeln!(out, "{} {crc:08x} {}", entry.offset(), to_hex(&entry))
                    .map_err(|error| error.to_string())?;
            }
            print!("{out}");
            log.close().await.map_err(|error| error.to_string())
        })
}

async fn open(dir: &Path, mode: IoMode, size: u64) -> Result<Log, String> {
    Log::builder(dir)
        .format(Format::V1)
        .io_mode(mode)
        .segment_size(size)
        .open()
        .await
        .map_err(|error| error.to_string())
}

fn from_hex(text: &str) -> Result<Vec<u8>, String> {
    let digit = |byte: u8| {
        char::from(byte)
            .to_digit(16)
            .ok_or_else(|| format!("not hex: {text:?}"))
    };
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(format!("odd hex length: {text:?}"));
    }
    bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|[high, low]| {
            let value = digit(*high)? * 16 + digit(*low)?;
            Ok(u8::try_from(value).expect("two hex digits"))
        })
        .collect()
}

fn to_hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(2 * bytes.len());
    for byte in bytes {
        let _ = write!(text, "{byte:02x}");
    }
    text
}
