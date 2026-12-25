//! The metrics a log exports, read back through an OpenTelemetry
//! `ManualReader` the way an application's exporter would see them. The
//! reader collects on the simulation's thread: no exporter thread.
//!
//! nanometer registers each metric with the provider of the first log that
//! makes it, process-wide, and keeps one series per set of attributes for
//! the whole process. Every run here shares one provider, and each tags its
//! logs with a `test.run` attribute no other run uses at the same time, so
//! that seeds running side by side read only their own series.
//!
//! Histograms (the durations, `fanwal.append.batch.entries` and
//! `fanwal.cursor.lag`) are not read back: nanometer exports them only
//! through its `Producer`, which needs an OpenTelemetry SDK with
//! `MetricProducer`, and 0.33.1 has none. Only sums reach this reader.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use fanwal::{CommitWatch, Error, Format, Log, LogBuilder};
use opentelemetry::KeyValue;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{
    InstrumentKind, ManualReader, Pipeline, SdkMeterProvider, Temporality,
};

use common::{
    BLOCK, CHUNK, Settings, SimHooks, append_all, entry, file_names, own_buffer, pause,
    segment_files,
};

const DIR: &str = "/wal";

/// The memory every log here may take, so that what the writer wrote stays
/// cached.
const MEMORY: usize = 16 * CHUNK;

/// The values of `error.type`.
const ERROR_TYPES: [&str; 13] = [
    "trimmed",
    "out_of_range",
    "entry_too_large",
    "failed",
    "closed",
    "no_runtime",
    "invalid_option",
    "corrupt",
    "io",
    "unsupported_format",
    "below_commit",
    "disk_full",
    "write_failed",
];

/// The `ManualReader` the provider collects through, which the tests keep a
/// handle to.
#[derive(Clone, Debug)]
struct Reader(Arc<ManualReader>);

impl MetricReader for Reader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.0.register_pipeline(pipeline);
    }

    fn collect(&self, metrics: &mut ResourceMetrics) -> OTelSdkResult {
        self.0.collect(metrics)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.0.temporality(kind)
    }
}

/// The provider every run shares, and its reader.
///
/// Made outside the simulation, once per process, with nanometer's clock:
/// the first latency handle calibrates it against the real clock, which
/// virtual time doesn't move.
static METRICS: LazyLock<(SdkMeterProvider, Reader)> = LazyLock::new(|| {
    compio_sim::outside_simulation(|| {
        let reader = Reader(Arc::new(ManualReader::builder().build()));
        let provider = SdkMeterProvider::builder()
            .with_reader(reader.clone())
            .build();
        let warm_up = nanometer::Meter::new(&provider, "fanwal-integration");
        drop(warm_up.latency(nanometer::LatencyDef::new("clock.calibration"), &[]));
        (provider, reader)
    })
});

/// How many runs may record at once: every test of this file, each with
/// several seeds in flight.
const SLOTS: usize = 256;

/// Which `test.run` values are in use.
static TAKEN: [AtomicBool; SLOTS] = [const { AtomicBool::new(false) }; SLOTS];

/// One run's view of the metrics: its logs carry its `test.run`.
///
/// The OpenTelemetry SDK keeps at most 2000 attribute sets per metric, and
/// nanometer keeps every series it has seen, so runs reuse a few `test.run`
/// values: a run takes the lowest free one and reads its counts from what
/// the series held when it started.
struct Run {
    slot: usize,
    id: String,
    settings: Settings,
    /// What the run's series held when it started.
    baseline: HashMap<(String, Vec<(String, String)>), i64>,
}

impl Run {
    fn new() -> Run {
        LazyLock::force(&METRICS);
        let slot = (0..SLOTS)
            .find(|slot| {
                TAKEN[*slot]
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            })
            .expect("a free test.run value");
        let id = slot.to_string();
        let baseline = collect_all()
            .into_iter()
            .filter(|point| point.has("test.run", &id))
            .map(|point| ((point.name, point.attributes), point.value))
            .collect();
        Run {
            slot,
            id,
            settings: Settings::draw(),
            baseline,
        }
    }

    fn tag(&self) -> KeyValue {
        KeyValue::new("test.run", self.id.clone())
    }

    /// A log in `dir` recording through the shared provider, with the
    /// run's attribute and `extra`.
    fn builder(&self, dir: &Path, extra: &[KeyValue]) -> LogBuilder {
        let mut attributes = vec![self.tag()];
        attributes.extend_from_slice(extra);
        self.settings
            .builder(dir)
            .buffer(&own_buffer(MEMORY))
            .meter_provider(&METRICS.0)
            .metric_attributes(&attributes)
    }

    /// Every point of the run's logs whose `fanwal.log` is `log`, less what
    /// its series held before the run.
    fn collect(&self, log: &str) -> Vec<Point> {
        let mut points = collect_all();
        points.retain(|point| point.has("test.run", &self.id) && point.has("fanwal.log", log));
        for point in &mut points {
            let key = (point.name.clone(), point.attributes.clone());
            point.value -= self.baseline.get(&key).copied().unwrap_or(0);
        }
        points
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        TAKEN[self.slot].store(false, Ordering::Release);
    }
}

/// One data point of a sum: its metric, attributes and value.
#[derive(Debug)]
struct Point {
    name: String,
    attributes: Vec<(String, String)>,
    value: i64,
}

impl Point {
    fn has(&self, key: &str, value: &str) -> bool {
        self.attributes.iter().any(|(k, v)| k == key && v == value)
    }
}

/// Every point fanwal exported.
fn collect_all() -> Vec<Point> {
    let mut metrics = ResourceMetrics::default();
    METRICS
        .1
        .collect(&mut metrics)
        .expect("the reader collects");
    let mut points = Vec::new();
    for scope in metrics.scope_metrics() {
        if scope.scope().name() != "fanwal" {
            continue;
        }
        for metric in scope.metrics() {
            let name = metric.name().to_string();
            let attributes = |attributes: &mut dyn Iterator<Item = &KeyValue>| {
                attributes
                    .map(|kv| (kv.key.to_string(), kv.value.as_str().into_owned()))
                    .collect::<Vec<_>>()
            };
            match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                    for point in sum.data_points() {
                        points.push(Point {
                            name: name.clone(),
                            attributes: attributes(&mut point.attributes()),
                            value: i64::try_from(point.value()).expect("a count"),
                        });
                    }
                }
                AggregatedMetrics::I64(MetricData::Sum(sum)) => {
                    for point in sum.data_points() {
                        points.push(Point {
                            name: name.clone(),
                            attributes: attributes(&mut point.attributes()),
                            value: point.value(),
                        });
                    }
                }
                _ => {}
            }
        }
    }
    points
}

/// The sum of `name`'s points that carry every attribute in `with`, or
/// `None` when it has no such point.
fn value(points: &[Point], name: &str, with: &[(&str, &str)]) -> Option<i64> {
    let matching: Vec<&Point> = points
        .iter()
        .filter(|point| point.name == name && with.iter().all(|(k, v)| point.has(k, v)))
        .collect();
    (!matching.is_empty()).then(|| matching.iter().map(|point| point.value).sum())
}

/// [`value`], for a metric that must be there.
fn get(points: &[Point], name: &str, with: &[(&str, &str)]) -> i64 {
    value(points, name, with).unwrap_or_else(|| panic!("no {name} with {with:?}"))
}

/// The bytes of the entries in `offsets`.
fn bytes(offsets: std::ops::Range<u64>) -> i64 {
    offsets.map(|offset| entry(offset).len() as i64).sum()
}

async fn read_all(log: &Log, from: u64, to: u64) {
    let mut cursor = log.cursor(from).expect("a cursor inside the log");
    for offset in from..to {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "in order");
    }
}

/// The segment files and spares in `dir`, as the metrics count them.
async fn files(dir: &Path) -> (i64, i64) {
    let (segments, spares) = segment_files(dir).await;
    (
        i64::try_from(segments).expect("a count"),
        i64::try_from(spares).expect("a count"),
    )
}

#[compio_sim::test]
async fn a_log_without_a_provider_records_nothing() {
    let run = Run::new();
    let log = run
        .settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    log.append(log.next_offset(), b"entry")
        .await
        .expect("appends");
    read_all(&log, 0, 1).await;
    assert!(
        collect_all()
            .iter()
            .all(|point| !point.has("fanwal.log", DIR)
                || point.attributes.iter().any(|(key, _)| key == "test.run")),
        "no series without the run's attribute names the log"
    );
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn every_series_is_there_once_the_log_opens() {
    let run = Run::new();
    let log = run
        .builder(Path::new(DIR), &[])
        .open()
        .await
        .expect("opens");
    let points = run.collect(DIR);
    for kind in ERROR_TYPES {
        assert_eq!(
            get(&points, "fanwal.append.errors", &[("error.type", kind)]),
            0,
            "no {kind} errors yet"
        );
    }
    for kind in ERROR_TYPES.iter().copied().chain(["before_trim"]) {
        assert_eq!(
            get(&points, "fanwal.trim.errors", &[("error.type", kind)]),
            0,
            "no {kind} trim errors yet"
        );
    }
    for metric in [
        "fanwal.append.bytes",
        "fanwal.append.entries",
        "fanwal.cursors.open",
        "fanwal.cursor.read.bytes",
        "fanwal.cursor.read.entries",
        "fanwal.cache.prefetches",
        "fanwal.cache.evictions",
        "fanwal.trims",
        "fanwal.truncates",
        "fanwal.index.errors",
        "fanwal.write.recoveries",
    ] {
        assert_eq!(get(&points, metric, &[]), 0, "{metric}");
    }
    for result in ["hit", "miss"] {
        assert_eq!(
            get(
                &points,
                "fanwal.cache.lookups",
                &[("fanwal.cache.result", result)]
            ),
            0,
            "no cache {result}s yet"
        );
    }
    let segment = i64::try_from(run.settings.segment_size()).expect("small");
    assert_eq!(get(&points, "fanwal.segments", &[]), 1, "one segment");
    assert_eq!(get(&points, "fanwal.disk.size", &[]), segment, "its size");
    assert_eq!(
        get(&points, "fanwal.cache.limit", &[]),
        MEMORY as i64,
        "the memory limit"
    );
    assert_eq!(get(&points, "fanwal.cache.usage", &[]), 0, "nothing cached");
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn appends_count_their_entries_bytes_and_writes() {
    let run = Run::new();
    let dir = Path::new(DIR);
    let log = run.builder(dir, &[]).open().await.expect("opens");
    append_all(&log, 0..500).await;
    settle().await;
    let points = run.collect(DIR);
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 500, "entries");
    assert_eq!(
        get(&points, "fanwal.append.bytes", &[]),
        bytes(0..500),
        "their bytes"
    );
    let write = [("disk.io.direction", "write")];
    let writes = get(&points, "fanwal.disk.operations", &write);
    assert!((1..=500).contains(&writes), "{writes} writes");
    assert!(
        get(&points, "fanwal.disk.io", &write) > bytes(0..500),
        "framing adds to what was appended"
    );
    assert!(
        get(&points, "fanwal.cache.usage", &[]) > 0,
        "everything the writer wrote is in the cache"
    );

    let (segments, spares) = files(dir).await;
    let segment = i64::try_from(run.settings.segment_size()).expect("small");
    assert!(segments > 1, "the entries fill more than one segment");
    assert_eq!(get(&points, "fanwal.segments", &[]), segments, "segments");
    assert_eq!(
        get(&points, "fanwal.disk.size", &[]),
        (segments + spares) * segment,
        "every file counts"
    );
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn failed_appends_are_counted_by_what_went_wrong() {
    let run = Run::new();
    let log = run
        .builder(Path::new(DIR), &[])
        .open()
        .await
        .expect("opens");
    let too_large = log.append(log.next_offset(), &vec![0; 32 << 10]).await;
    assert!(
        matches!(too_large, Err(Error::EntryTooLarge { .. })),
        "{too_large:?}"
    );
    // A future dropped unpolled was counted when `append` refused it.
    drop(log.append(log.next_offset(), &vec![0; 32 << 10]));
    let handle = log.clone();
    log.close().await.expect("closes");
    assert!(
        matches!(
            handle.append(handle.next_offset(), b"late").await,
            Err(Error::Closed)
        ),
        "closed"
    );

    let points = run.collect(DIR);
    let errors = |kind| get(&points, "fanwal.append.errors", &[("error.type", kind)]);
    assert_eq!(errors("entry_too_large"), 2, "both refused entries");
    assert_eq!(errors("closed"), 1, "the late append");
    assert_eq!(errors("io"), 0, "no I/O error");
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 0, "no entry");
}

#[compio_sim::test]
async fn a_failed_append_is_counted_once_and_so_is_the_recovery() {
    let run = Run::new();
    let dir = Path::new(DIR);
    let log = run.builder(dir, &[]).open().await.expect("opens");
    Disk::current().fail_at(
        1,
        libc::EIO,
        OpFilter::any().under(dir).kinds([DiskOp::Write]),
    );
    let append = log.append(log.next_offset(), b"lost");
    assert!(
        matches!(append.await, Err(Error::WriteFailed(_))),
        "the write failed"
    );
    log.append(log.next_offset(), b"kept")
        .await
        .expect("the log recovered");
    Disk::current().stop_failing();

    let points = run.collect(DIR);
    let errors = |kind| get(&points, "fanwal.append.errors", &[("error.type", kind)]);
    assert_eq!(errors("write_failed"), 1, "one append, counted once");
    assert_eq!(errors("failed"), 0, "the log never stopped");
    assert_eq!(errors("io"), 0, "no I/O error counted against it");
    assert_eq!(
        get(&points, "fanwal.write.recoveries", &[]),
        1,
        "one recovery"
    );
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn cursors_count_what_they_read_and_are_counted_while_open() {
    let run = Run::new();
    let log = run
        .builder(Path::new(DIR), &[])
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..300).await;

    let mut first = log.cursor(0).expect("a cursor");
    let second = log.cursor(100).expect("a cursor");
    let points = run.collect(DIR);
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 2, "two open");

    for _ in 0..300 {
        first.next().await.expect("reads").expect("an entry");
    }
    drop(second);
    let points = run.collect(DIR);
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 1, "one dropped");
    assert_eq!(
        get(&points, "fanwal.cursor.read.entries", &[]),
        300,
        "entries read"
    );
    assert_eq!(
        get(&points, "fanwal.cursor.read.bytes", &[]),
        bytes(0..300),
        "bytes read"
    );
    // The writer cached what it wrote, so the cursor found it all there.
    let lookups = |result| {
        get(
            &points,
            "fanwal.cache.lookups",
            &[("fanwal.cache.result", result)],
        )
    };
    assert!(lookups("hit") > 0, "hits");
    assert_eq!(lookups("miss"), 0, "no miss");

    drop(first);
    let points = run.collect(DIR);
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 0, "none open");
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn a_reopened_log_reads_from_disk_and_prefetches() {
    let run = Run::new();
    let dir = Path::new(DIR);
    let log = run
        .builder(dir, &[])
        .prefetch(1)
        // Two chunks a segment, so a miss has a next chunk to prefetch.
        .segment_size(2 * CHUNK as u64)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1500).await;
    log.close().await.expect("closes");
    let before = run.collect(DIR);
    let read = [("disk.io.direction", "read")];
    let reads_before = value(&before, "fanwal.disk.operations", &read).unwrap_or(0);
    let bytes_before = value(&before, "fanwal.disk.io", &read).unwrap_or(0);

    // Recovery scans the last segment; the first ones are only on disk.
    let log = run
        .builder(dir, &[])
        .prefetch(1)
        .segment_size(2 * CHUNK as u64)
        .open()
        .await
        .expect("reopens");
    let points = run.collect(DIR);
    let reads = get(&points, "fanwal.disk.operations", &read);
    assert!(reads > reads_before, "recovery read the last segment");

    read_all(&log, 0, 1500).await;
    let points = run.collect(DIR);
    let lookups = |result| {
        get(
            &points,
            "fanwal.cache.lookups",
            &[("fanwal.cache.result", result)],
        )
    };
    assert!(lookups("miss") > 0, "misses");
    assert!(
        get(&points, "fanwal.cache.prefetches", &[]) > 0,
        "prefetches"
    );
    assert!(
        get(&points, "fanwal.disk.operations", &read) > reads,
        "reads from disk"
    );
    assert!(
        get(&points, "fanwal.disk.io", &read) >= bytes_before + 2 * BLOCK as i64,
        "every read is a whole chunk, at least two blocks"
    );
    // Counters add up across the two opens of the same directory.
    assert_eq!(
        get(&points, "fanwal.append.entries", &[]),
        1500,
        "both opens' appends"
    );
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn a_small_cache_counts_its_evictions() {
    let run = Run::new();
    let log = run
        .builder(Path::new(DIR), &[])
        .buffer(&own_buffer(2 * CHUNK))
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..1000).await;
    let points = run.collect(DIR);
    assert!(get(&points, "fanwal.cache.evictions", &[]) > 0, "evictions");
    assert!(
        get(&points, "fanwal.cache.usage", &[]) <= 2 * CHUNK as i64,
        "the cache stays under its limit"
    );
    assert_eq!(
        get(&points, "fanwal.cache.limit", &[]),
        2 * CHUNK as i64,
        "the limit"
    );
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn trims_and_truncates_are_counted_with_the_files_they_leave() {
    let run = Run::new();
    let dir = Path::new(DIR);
    let segment = i64::try_from(run.settings.segment_size()).expect("small");
    let log = run
        .builder(dir, &[])
        .recycle_segments(1)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..2000).await;
    log.trim(1500).await.expect("trims");
    settle().await;
    let points = run.collect(DIR);
    assert_eq!(get(&points, "fanwal.trims", &[]), 1, "one trim");
    assert_eq!(
        get(
            &points,
            "fanwal.trims",
            &[("fanwal.trim.trigger", "manual")]
        ),
        1,
        "started by Log::trim"
    );
    assert_eq!(
        get(&points, "fanwal.trims", &[("fanwal.trim.trigger", "auto")]),
        0,
        "none automatic"
    );
    let (segments, spares) = files(dir).await;
    let free = common::file_names(dir)
        .await
        .iter()
        .filter(|name| name.starts_with("free-"))
        .count();
    assert_eq!(free, 1, "one spare kept");
    assert_eq!(get(&points, "fanwal.segments", &[]), segments, "segments");
    assert_eq!(
        get(&points, "fanwal.disk.size", &[]),
        (segments + spares) * segment,
        "segments and spares"
    );

    log.truncate(1800).await.expect("truncates");
    assert!(log.truncate(5000).await.is_err(), "past the head");
    settle().await;
    let points = run.collect(DIR);
    assert_eq!(
        get(&points, "fanwal.truncates", &[]),
        1,
        "only the one that worked"
    );
    let (segments, spares) = files(dir).await;
    assert_eq!(get(&points, "fanwal.segments", &[]), segments, "segments");
    assert_eq!(
        get(&points, "fanwal.disk.size", &[]),
        (segments + spares) * segment,
        "segments and spares"
    );
    assert_eq!(
        get(&points, "fanwal.append.entries", &[]),
        2000,
        "the entries a truncate writes back are not appends"
    );
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn a_closed_log_takes_its_amounts_back_and_keeps_its_counts() {
    let run = Run::new();
    let log = run
        .builder(Path::new(DIR), &[])
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..400).await;
    let cursor = log.cursor(0).expect("a cursor");
    log.clone().close().await.expect("closes");

    let points = run.collect(DIR);
    for amount in [
        "fanwal.disk.size",
        "fanwal.segments",
        "fanwal.cache.usage",
        "fanwal.cache.limit",
    ] {
        assert_eq!(get(&points, amount, &[]), 0, "{amount}");
    }
    assert_eq!(
        get(&points, "fanwal.cursors.open", &[]),
        1,
        "a cursor is counted until it is dropped"
    );
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 400, "kept");

    drop(cursor);
    drop(log);
    let points = run.collect(DIR);
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 0, "dropped");
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 400, "kept");
}

#[compio_sim::test]
async fn a_dropped_log_takes_its_amounts_back() {
    let run = Run::new();
    let log = run
        .builder(Path::new(DIR), &[])
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..100).await;
    drop(log);
    let points = run.collect(DIR);
    assert_eq!(get(&points, "fanwal.disk.size", &[]), 0, "no disk");
    assert_eq!(get(&points, "fanwal.cache.limit", &[]), 0, "no cache");
}

#[compio_sim::test]
async fn the_caller_adds_attributes_and_may_name_the_log() {
    let run = Run::new();
    // A directory of its own: other tests' series in the same `test.run`
    // don't carry the shard.
    let sharded = "/sharded";
    let log = run
        .builder(Path::new(sharded), &[KeyValue::new("shard", "7")])
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..10).await;
    let points = run.collect(sharded);
    assert!(
        points.iter().all(|point| point.has("shard", "7")),
        "every series carries the caller's attribute"
    );
    assert_eq!(
        get(&points, "fanwal.append.entries", &[("shard", "7")]),
        10,
        "counted under it"
    );
    log.close().await.expect("closes");

    let other = "/other";
    let log = run
        .builder(Path::new(other), &[KeyValue::new("fanwal.log", "named")])
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..5).await;
    assert!(
        run.collect(other).is_empty(),
        "the directory no longer names the log"
    );
    let points = run.collect("named");
    assert_eq!(
        get(&points, "fanwal.append.entries", &[]),
        5,
        "the caller's name does"
    );
    log.close().await.expect("closes");
}

/// Waits until `name` with `with` reaches at least 1.
async fn counted(run: &Run, name: &str, with: &[(&str, &str)]) -> Vec<Point> {
    for _ in 0..1000 {
        let points = run.collect(DIR);
        if value(&points, name, with).is_some_and(|value| value > 0) {
            return points;
        }
        pause(10).await;
    }
    panic!("{name} with {with:?} never counted");
}

#[compio_sim::test]
async fn automatic_trims_are_counted_apart() {
    let run = Run::new();
    let log = run
        .builder(Path::new(DIR), &[])
        .commit_watch(&CommitWatch::new(Some(u64::MAX - 1)))
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..2000).await;
    let points = counted(&run, "fanwal.trims", &[("fanwal.trim.trigger", "auto")]).await;
    assert_eq!(
        get(
            &points,
            "fanwal.trims",
            &[("fanwal.trim.trigger", "manual")]
        ),
        0,
        "no manual trim"
    );
    assert_eq!(get(&points, "fanwal.trim.errors", &[]), 0, "no error");
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn a_failed_before_trim_is_counted_and_skips_the_trim() {
    let run = Run::new();
    let applied = CommitWatch::new(Some(u64::MAX - 1));
    let log = run
        .builder(Path::new(DIR), &[])
        .commit_watch(&applied)
        .hooks(SimHooks::new(&applied, 5, 1.0))
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..2000).await;
    let points = counted(&run, "fanwal.trim.errors", &[("error.type", "before_trim")]).await;
    assert_eq!(get(&points, "fanwal.trims", &[]), 0, "nothing trimmed");
    assert_eq!(log.first_offset(), 0, "every segment kept");
    log.append(log.next_offset(), &entry(2000))
        .await
        .expect("the log goes on");
    log.close().await.expect("closes");
}

/// Lets the log's background work finish (the next segment file it makes
/// ready), so that its files on disk and its metrics agree.
async fn settle() {
    compio::time::sleep(Duration::from_millis(100)).await;
}

#[compio_sim::test]
async fn a_failed_index_write_is_counted_and_the_log_goes_on() {
    let run = Run::new();
    let dir = Path::new(DIR);
    let log = run
        .builder(dir, &[])
        .format(Format::V1)
        .open()
        .await
        .expect("opens");
    Disk::current().fail_at(
        1,
        libc::EIO,
        OpFilter::any()
            .under(dir.join("0.idxx"))
            .kinds([DiskOp::Write]),
    );
    append_all(&log, 0..2000).await;
    log.append(log.next_offset(), &entry(2000))
        .await
        .expect("the log goes on after the failed index write");
    log.close().await.expect("closes");
    Disk::current().stop_failing();
    let names = file_names(dir).await;
    assert!(
        names.iter().filter(|name| name.ends_with(".txnx")).count() > 1,
        "segment 0 was sealed: {names:?}"
    );
    assert!(
        !names.iter().any(|name| name == "0.idxx"),
        "the failed write left no torn index: {names:?}"
    );
    let points = run.collect(DIR);
    assert_eq!(
        get(&points, "fanwal.index.errors", &[]),
        1,
        "the index of segment 0"
    );

    let log = run
        .builder(dir, &[])
        .format(Format::V1)
        .open()
        .await
        .expect("reopens, rebuilding the index");
    read_all(&log, 0, 2001).await;
    log.close().await.expect("closes");
}
