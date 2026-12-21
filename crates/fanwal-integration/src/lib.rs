//! fanwal's integration tests on compio-sim. The tests are in `tests/`; they
//! build only with `--cfg compio_sim` on Linux (`just sim-test`).
//!
//! Each test runs under many seeds. A seed picks the I/O mode, the log's
//! sizes and the schedule, and a failing seed replays exactly with
//! `just sim-replay <seed> <test>`.
