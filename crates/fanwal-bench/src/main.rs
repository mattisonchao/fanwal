//! fanwal's benchmarks and crash tests.
//!
//! ```text
//! fanwal-bench append  --dir D [--appenders 16] [--size 1024] [--seconds 3] [--mode auto]
//! fanwal-bench fanout  --dir D [--cursors 8] [--size 1024] [--seconds 3] [--memory 67108864]
//! fanwal-bench matrix  --dir D [--seconds 3]
//! fanwal-bench crash   --dir D [--rounds 10] [--mode auto]
//! fanwal-bench interop-write --dir D --plan P --segment-size S [--mode auto]
//! fanwal-bench interop-dump  --dir D --segment-size S [--mode auto]
//! fanwal-bench perf    --dir D --format v1|v2 --entry-bytes N --batch B --seconds S [--mode auto]
//! ```
//!
//! `--dir` should be on the disk being measured; each run uses a fresh
//! subdirectory and removes it.

mod args;
mod bench;
mod crash;
mod data;
mod interop;
mod perf;

use std::process::ExitCode;

fn main() -> ExitCode {
    let args = args::Args::parse(std::env::args().skip(1));
    let result = match args.command() {
        Some("append") => bench::append_command(&args),
        Some("fanout") => bench::fanout_command(&args),
        Some("matrix") => bench::matrix_command(&args),
        Some("crash") => crash::crash_command(&args),
        Some("crash-child") => crash::child_command(&args),
        Some("interop-write") => interop::write_command(&args),
        Some("interop-dump") => interop::dump_command(&args),
        Some("perf") => perf::perf_command(&args),
        _ => Err(
            "usage: fanwal-bench append|fanout|matrix|crash|interop-write|interop-dump|perf --dir DIR [options]"
                .to_owned(),
        ),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("fanwal-bench: {error}");
            ExitCode::FAILURE
        }
    }
}
