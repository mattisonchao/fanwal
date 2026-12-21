//! The metrics a log exports, read back through an OpenTelemetry
//! `ManualReader` the way an application's exporter would see them.
//! `FANWAL_IO_MODE=buffered` forces the buffered fallback, as in `log.rs`.
//!
//! nanometer registers each metric with the provider of the first log that
//! makes it, process-wide, so every test here shares one provider and reads
//! only the series of its own log: `fanwal.log` is the test's own directory.
//!
//! Histograms (the durations, `fanwal.append.batch.entries` and
//! `fanwal.cursor.lag`) are not read back: nanometer exports them only
//! through its `Producer`, which needs an OpenTelemetry SDK with
//! `MetricProducer`, and 0.33.1 has none. Only sums reach this reader.

#![allow(
    clippy::unwrap_used,
    reason = "a failed unwrap fails the test, in helpers too"
)]

use std::path::Path;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use fanwal::{Error, IoMode, Log, LogBuilder};
use opentelemetry::KeyValue;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{
    InstrumentKind, ManualReader, Pipeline, SdkMeterProvider, Temporality,
};

const CHUNK: usize = 32 << 10;
const SEGMENT: u64 = 4 * CHUNK as u64;
const MEMORY: usize = 16 * CHUNK;

/// The values of `error.type`.
const ERROR_TYPES: [&str; 9] = [
    "trimmed",
    "out_of_range",
    "entry_too_large",
    "failed",
    "closed",
    "no_runtime",
    "invalid_option",
    "corrupt",
    "io",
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

/// The provider every test shares, and its reader.
static METRICS: LazyLock<(SdkMeterProvider, Reader)> = LazyLock::new(|| {
    let reader = Reader(Arc::new(ManualReader::builder().build()));
    let provider = SdkMeterProvider::builder()
        .with_reader(reader.clone())
        .build();
    (provider, reader)
});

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

/// Every point fanwal exported for the log whose `fanwal.log` is `log`.
fn collect(log: &str) -> Vec<Point> {
    let mut metrics = ResourceMetrics::default();
    METRICS.1.collect(&mut metrics).unwrap();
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
                            value: i64::try_from(point.value()).unwrap(),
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
    points.retain(|point| point.has("fanwal.log", log));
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

fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory")
}

fn io_mode() -> IoMode {
    match std::env::var("FANWAL_IO_MODE").as_deref() {
        Ok("buffered") => IoMode::Buffered,
        Ok("direct") => IoMode::Direct,
        _ => IoMode::Auto,
    }
}

/// A log with small chunks and segments, recording through the shared
/// provider.
fn builder(dir: &Path) -> LogBuilder {
    Log::builder(dir)
        .io_mode(io_mode())
        .chunk_size(CHUNK)
        .segment_size(SEGMENT)
        .memory_limit(MEMORY)
        .max_entry_size(16 << 10)
        .meter_provider(&METRICS.0)
}

/// The name `fanwal.log` has for the log in `dir`.
fn name(dir: &Path) -> String {
    dir.display().to_string()
}

/// The entry with `offset`: its size and bytes follow from the offset.
fn entry(offset: u64) -> Vec<u8> {
    let len = usize::try_from(offset * 37 % 700 + 1).unwrap();
    vec![u8::try_from(offset % 256).unwrap(); len]
}

/// The bytes of the entries in `offsets`.
fn bytes(offsets: std::ops::Range<u64>) -> i64 {
    offsets.map(|offset| entry(offset).len() as i64).sum()
}

async fn append_all(log: &Log, offsets: std::ops::Range<u64>) {
    let appends: Vec<_> = offsets
        .clone()
        .map(|offset| log.append(&entry(offset)))
        .collect();
    for (append, offset) in appends.into_iter().zip(offsets) {
        assert_eq!(append.await.unwrap(), offset);
    }
}

async fn read_all(log: &Log, from: u64, to: u64) {
    let mut cursor = log.cursor(from).unwrap();
    for offset in from..to {
        let read = cursor.next().await.unwrap().expect("an entry");
        assert_eq!(read.offset(), offset);
    }
}

/// The segment files and spares in `dir`.
fn segment_files(dir: &Path) -> (i64, i64) {
    let mut segments = 0;
    let mut spares = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if name.starts_with("free-") {
            spares += 1;
        } else if name.ends_with(".seg") {
            segments += 1;
        }
    }
    (segments, spares)
}

#[compio::test]
async fn a_log_without_a_provider_records_nothing() {
    let dir = temp_dir();
    let log = Log::builder(dir.path())
        .io_mode(io_mode())
        .open()
        .await
        .unwrap();
    log.append(b"entry").await.unwrap();
    read_all(&log, 0, 1).await;
    assert!(collect(&name(dir.path())).is_empty());
    log.close().await.unwrap();
}

#[compio::test]
async fn every_series_is_there_once_the_log_opens() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    let points = collect(&name(dir.path()));
    for kind in ERROR_TYPES {
        assert_eq!(
            get(&points, "fanwal.append.errors", &[("error.type", kind)]),
            0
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
            0
        );
    }
    assert_eq!(get(&points, "fanwal.segments", &[]), 1);
    assert_eq!(get(&points, "fanwal.disk.size", &[]), SEGMENT as i64);
    assert_eq!(get(&points, "fanwal.cache.limit", &[]), MEMORY as i64);
    assert_eq!(get(&points, "fanwal.cache.usage", &[]), 0);
    log.close().await.unwrap();
}

#[compio::test]
async fn appends_count_their_entries_bytes_and_writes() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..500).await;
    let points = collect(&name(dir.path()));
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 500);
    assert_eq!(get(&points, "fanwal.append.bytes", &[]), bytes(0..500));
    let write = [("disk.io.direction", "write")];
    let writes = get(&points, "fanwal.disk.operations", &write);
    assert!((1..=500).contains(&writes), "{writes} writes");
    // Framing adds to what was appended.
    assert!(get(&points, "fanwal.disk.io", &write) > bytes(0..500));
    // Everything the writer wrote is in the cache.
    assert!(get(&points, "fanwal.cache.usage", &[]) > 0);

    let (segments, spares) = segment_files(dir.path());
    assert!(segments > 1, "the entries fill more than one segment");
    assert_eq!(get(&points, "fanwal.segments", &[]), segments);
    assert_eq!(
        get(&points, "fanwal.disk.size", &[]),
        (segments + spares) * SEGMENT as i64
    );
    log.close().await.unwrap();
}

#[compio::test]
async fn failed_appends_are_counted_by_what_went_wrong() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    let too_large = log.append(&vec![0; 32 << 10]).await;
    assert!(matches!(too_large, Err(Error::EntryTooLarge { .. })));
    // A future dropped unpolled was counted when `append` refused it.
    drop(log.append(&vec![0; 32 << 10]));
    let handle = log.clone();
    log.close().await.unwrap();
    assert!(matches!(handle.append(b"late").await, Err(Error::Closed)));

    let points = collect(&name(dir.path()));
    let errors = |kind| get(&points, "fanwal.append.errors", &[("error.type", kind)]);
    assert_eq!(errors("entry_too_large"), 2);
    assert_eq!(errors("closed"), 1);
    assert_eq!(errors("io"), 0);
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 0);
}

#[compio::test]
async fn cursors_count_what_they_read_and_are_counted_while_open() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..300).await;

    let mut first = log.cursor(0).unwrap();
    let second = log.cursor(100).unwrap();
    let points = collect(&name(dir.path()));
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 2);

    for _ in 0..300 {
        first.next().await.unwrap().expect("an entry");
    }
    drop(second);
    let points = collect(&name(dir.path()));
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 1);
    assert_eq!(get(&points, "fanwal.cursor.read.entries", &[]), 300);
    assert_eq!(get(&points, "fanwal.cursor.read.bytes", &[]), bytes(0..300));
    // The writer cached what it wrote, so the cursor found it all there.
    let lookups = |result| {
        get(
            &points,
            "fanwal.cache.lookups",
            &[("fanwal.cache.result", result)],
        )
    };
    assert!(lookups("hit") > 0);
    assert_eq!(lookups("miss"), 0);

    drop(first);
    let points = collect(&name(dir.path()));
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 0);
    log.close().await.unwrap();
}

#[compio::test]
async fn a_reopened_log_reads_from_disk_and_prefetches() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..1500).await;
    log.close().await.unwrap();
    let before = collect(&name(dir.path()));
    let read = [("disk.io.direction", "read")];
    let reads_before = value(&before, "fanwal.disk.operations", &read).unwrap_or(0);
    let bytes_before = value(&before, "fanwal.disk.io", &read).unwrap_or(0);

    // Recovery scans the last segment; the first ones are only on disk.
    let log = builder(dir.path()).open().await.unwrap();
    let points = collect(&name(dir.path()));
    let reads = get(&points, "fanwal.disk.operations", &read);
    assert!(reads > reads_before, "recovery read the last segment");

    read_all(&log, 0, 1500).await;
    let points = collect(&name(dir.path()));
    let lookups = |result| {
        get(
            &points,
            "fanwal.cache.lookups",
            &[("fanwal.cache.result", result)],
        )
    };
    assert!(lookups("miss") > 0);
    assert!(get(&points, "fanwal.cache.prefetches", &[]) > 0);
    assert!(get(&points, "fanwal.disk.operations", &read) > reads);
    assert!(
        get(&points, "fanwal.disk.io", &read) >= bytes_before + CHUNK as i64,
        "every read is a whole chunk"
    );
    // Counters add up across the two opens of the same directory.
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 1500);
    log.close().await.unwrap();
}

#[compio::test]
async fn a_small_cache_counts_its_evictions() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .memory_limit(2 * CHUNK)
        .open()
        .await
        .unwrap();
    append_all(&log, 0..1000).await;
    let points = collect(&name(dir.path()));
    assert!(get(&points, "fanwal.cache.evictions", &[]) > 0);
    assert!(get(&points, "fanwal.cache.usage", &[]) <= 2 * CHUNK as i64);
    assert_eq!(get(&points, "fanwal.cache.limit", &[]), 2 * CHUNK as i64);
    log.close().await.unwrap();
}

#[compio::test]
async fn trims_and_truncates_are_counted_with_the_files_they_leave() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .recycle_segments(1)
        .open()
        .await
        .unwrap();
    append_all(&log, 0..2000).await;
    log.trim(1500).await.unwrap();
    let points = collect(&name(dir.path()));
    assert_eq!(get(&points, "fanwal.trims", &[]), 1);
    let (segments, spares) = segment_files(dir.path());
    assert_eq!(spares, 1);
    assert_eq!(get(&points, "fanwal.segments", &[]), segments);
    assert_eq!(
        get(&points, "fanwal.disk.size", &[]),
        (segments + spares) * SEGMENT as i64
    );

    log.truncate(1800).await.unwrap();
    assert!(log.truncate(5000).await.is_err());
    let points = collect(&name(dir.path()));
    assert_eq!(
        get(&points, "fanwal.truncates", &[]),
        1,
        "only the one that worked"
    );
    let (segments, spares) = segment_files(dir.path());
    assert_eq!(get(&points, "fanwal.segments", &[]), segments);
    assert_eq!(
        get(&points, "fanwal.disk.size", &[]),
        (segments + spares) * SEGMENT as i64
    );
    // The entries a truncate writes back are not appends.
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 2000);
    log.close().await.unwrap();
}

#[compio::test]
async fn a_closed_log_takes_its_amounts_back_and_keeps_its_counts() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    let cursor = log.cursor(0).unwrap();
    log.clone().close().await.unwrap();

    let points = collect(&name(dir.path()));
    for amount in [
        "fanwal.disk.size",
        "fanwal.segments",
        "fanwal.cache.usage",
        "fanwal.cache.limit",
    ] {
        assert_eq!(get(&points, amount, &[]), 0, "{amount}");
    }
    // A cursor is counted until it is dropped.
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 1);
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 400);

    drop(cursor);
    drop(log);
    let points = collect(&name(dir.path()));
    assert_eq!(get(&points, "fanwal.cursors.open", &[]), 0);
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 400);
}

#[compio::test]
async fn a_dropped_log_takes_its_amounts_back() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..100).await;
    drop(log);
    let points = collect(&name(dir.path()));
    assert_eq!(get(&points, "fanwal.disk.size", &[]), 0);
    assert_eq!(get(&points, "fanwal.cache.limit", &[]), 0);
}

#[compio::test]
async fn the_caller_adds_attributes_and_may_name_the_log() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .metric_attributes(&[KeyValue::new("shard", "7")])
        .open()
        .await
        .unwrap();
    append_all(&log, 0..10).await;
    let points = collect(&name(dir.path()));
    assert!(points.iter().all(|point| point.has("shard", "7")));
    assert_eq!(get(&points, "fanwal.append.entries", &[("shard", "7")]), 10);
    log.close().await.unwrap();

    let other = temp_dir();
    let named = format!("{}-named", name(other.path()));
    let log = builder(other.path())
        .metric_attributes(&[KeyValue::new("fanwal.log", named.clone())])
        .open()
        .await
        .unwrap();
    append_all(&log, 0..5).await;
    assert!(collect(&name(other.path())).is_empty());
    let points = collect(&named);
    assert_eq!(get(&points, "fanwal.append.entries", &[]), 5);
    log.close().await.unwrap();
}
