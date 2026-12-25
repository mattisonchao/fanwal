---
name: metrics
description: Export a fanwal log's metrics through OpenTelemetry - setup, attributes, and what every metric measures. Use when monitoring fanwal or turning its metrics off.
---

# Metrics

A log records its metrics with [nanometer](https://docs.rs/nanometer) handles
and exports them through the OpenTelemetry meter provider your application
already has. The handles are made when the log opens; recording one costs a few
nanoseconds and never allocates. A log opened without a provider records
nothing and reads no clock for a metric.

## Setup

```toml
[dependencies]
fanwal = "0.8.0"
opentelemetry = "=0.33.1"
opentelemetry_sdk = { version = "=0.33.1", features = ["metrics"] }
```

```rust
use opentelemetry::KeyValue;

let log = fanwal::Log::builder("/data/wal")
    .meter_provider(&provider)
    .metric_attributes(&[KeyValue::new("shard", "7")])
    .open()
    .await?;
```

- The instrumentation scope is `fanwal`.
- fanwal uses `opentelemetry` 0.33.1, the version nanometer pins, so the
  provider must come from that version.
- Counters and up-down counters export through any reader. Histograms (every
  `*.duration`, `fanwal.append.batch.entries` and `fanwal.cursor.lag`) export
  only through nanometer's `Producer`, registered with your metric reader; see
  nanometer's README, *Exporting histograms*.
- nanometer keeps one process-wide registry keyed by scope and metric name, and
  registers a metric with the provider of the first log that makes it. Give
  every log of a process the same provider and tell them apart by attributes.
- All of this is the `opentelemetry` feature, on by default. Turn it off with
  `default-features = false`: `meter_provider` and `metric_attributes` are then
  gone, and neither `opentelemetry` nor `nanometer` is in your tree. That also
  lowers fanwal's minimum Rust from 1.99 to 1.95.

```mermaid
flowchart LR
    log[Log: nanometer handles] -->|observable sums| provider[your MeterProvider]
    log -->|histograms| producer[nanometer Producer]
    producer --> reader[your metric reader]
    provider --> reader
    reader --> exporter[OTLP, Prometheus, ...]
```

## Attributes

Every series carries `fanwal.log`, the directory the log was opened at, then the
attributes from `metric_attributes`. Of a key given twice the last value wins, so
passing `fanwal.log` names the log yourself.

| Attribute | On | Values |
|---|---|---|
| `fanwal.log` | everything | the log's directory, or the name you gave it |
| `error.type` | `fanwal.append.errors`, `fanwal.trim.errors` | `trimmed`, `out_of_range`, `entry_too_large`, `failed`, `closed`, `no_runtime`, `invalid_option`, `corrupt`, `io`, `unsupported_format`, `below_commit`, `disk_full`, `write_failed`, `out_of_order`; on `fanwal.trim.errors` also `before_trim` |
| `fanwal.trim.trigger` | `fanwal.trims` | `manual` (`Log::trim`), `auto` (the trimmer, with an applied watch) |
| `disk.io.direction` | `fanwal.disk.io`, `fanwal.disk.operations` | `read`, `write` |
| `fanwal.cache.result` | `fanwal.cache.lookups` | `hit`, `miss` |

Every series exists, at zero, from the moment the log opens: each `error.type`
of `fanwal.append.errors` and `fanwal.trim.errors`, and both triggers of
`fanwal.trims`, included.

## Appends

| Metric | Instrument | Unit | What it measures |
|---|---|---|---|
| `fanwal.append.duration` | histogram | s | Time from the `append` call until its entry is durable, for appends whose future is awaited to the end |
| `fanwal.append.bytes` | counter | By | Bytes of the entries written to disk |
| `fanwal.append.entries` | counter | `{entry}` | Entries written to disk |
| `fanwal.append.batch.entries` | histogram | `{entry}` | Entries in each record the writer wrote: how much it batched |
| `fanwal.append.errors` | counter | `{error}` | Appends that failed, by `error.type` |

An append that failed is counted once: when `append` refuses it (too large, a
failed or closed log), or when its future resolves to an error. Entries a
`truncate` writes back are not counted as appends. After a failed write every
append waiting for it resolves to `failed`, and so is counted under `failed`.

## Disk

| Metric | Instrument | Unit | What it measures |
|---|---|---|---|
| `fanwal.disk.io` | counter | By | Bytes the log read from and wrote to its segment files, by `disk.io.direction` |
| `fanwal.disk.operations` | counter | `{operation}` | Reads and writes of segment files, by `disk.io.direction` |
| `fanwal.disk.write.duration` | histogram | s | Time a write of a record takes, its sync included |
| `fanwal.disk.sync.duration` | histogram | s | Time a sync of the log's directory takes after `trim` or `truncate` removes or renames segment files |
| `fanwal.disk.size` | up-down counter | By | Bytes of the log's segment files, spares and the next file made ready included |
| `fanwal.segments` | up-down counter | `{segment}` | Segments the log holds, spares not included |

- Writes are the records the writer appends, framed: what `append` wrote plus
  the record framing, not the page padding of direct I/O. Reads are whole
  chunks (cursor misses, prefetches, recovery and the scan of a truncate).
- A record's data is durable when its write returns:
  `O_DSYNC` on Linux, a full fsync right after the write on macOS. That time is
  in `fanwal.disk.write.duration`; there is no separate data sync to time.
- Segment files are created at `segment_size`, so `fanwal.disk.size` is
  `(segments + spares + next) × segment_size`, where `next` is 1 while the
  next segment file is made ready (from when the segment being written is half
  full until the roll-over takes it).

## Cursors

| Metric | Instrument | Unit | What it measures |
|---|---|---|---|
| `fanwal.cursors.open` | up-down counter | `{cursor}` | Cursors opened and not yet dropped |
| `fanwal.cursor.read.bytes` | counter | By | Bytes of the entries cursors returned |
| `fanwal.cursor.read.entries` | counter | `{entry}` | Entries cursors returned |
| `fanwal.cursor.lag` | histogram | `{entry}` | For each entry a cursor returns, the entries between it and the head |

Lag is in entries, not bytes: offsets are what a cursor and the head are
measured in, and an entry count needs no lookup of where each one is. A cursor
that keeps up records 0.

## Cache

| Metric | Instrument | Unit | What it measures |
|---|---|---|---|
| `fanwal.cache.usage` | up-down counter | By | Memory the log's own cached chunks take |
| `fanwal.cache.limit` | up-down counter | By | The memory limit of the `Permits` the log's buffer takes from |
| `fanwal.cache.lookups` | counter | `{lookup}` | Chunks cursors looked for, by `fanwal.cache.result` |
| `fanwal.cache.prefetches` | counter | `{chunk}` | Chunks read from disk ahead of the cursors |
| `fanwal.cache.evictions` | counter | `{chunk}` | Chunks evicted to make room |

A miss is a read from disk; cursors waiting for the same chunk share one read.
Chunks dropped by `trim`, `truncate` or `close` are not evictions.

Logs that share a `Buffer` (`LogBuilder::buffer`) report per log: `fanwal.cache.usage` is the memory of the log's own chunks, so the sum over the logs is the buffer's usage, and it drops when another log's insert evicts this log's chunks. `fanwal.cache.evictions` counts the log's chunks that were evicted, whichever log of the buffer made room. Each log reports its permits' limit as its `fanwal.cache.limit`, so summing that series over logs that share permits overstates the budget: take it per log, or use `Permits::memory_limit`.

## Lifecycle

| Metric | Instrument | Unit | What it measures |
|---|---|---|---|
| `fanwal.trims` | counter | `{trim}` | Trims that succeeded, by `fanwal.trim.trigger` |
| `fanwal.trim.errors` | counter | `{error}` | Automatic trims that failed, by `error.type`: `before_trim` when the hook failed and the trim was skipped, or the error removing files (`io`). A manual trim returns its error instead |
| `fanwal.truncates` | counter | `{truncate}` | Truncates and resets that succeeded |
| `fanwal.index.errors` | counter | `{error}` | V1 index files (`.idxx`) that failed to write. Not fatal: the log goes on, and the next open rebuilds the index from its segment |
| `fanwal.write.recoveries` | counter | `{recovery}` | Times the log recovered from a failed write or sync: it cut its segment back to the last durable entry and took appends again. The appends the failure dropped are `fanwal.append.errors` with `error.type` `write_failed` |
| `fanwal.recovery.duration` | histogram | s | Time `open` takes, the scan of the last segment included |

## Sizes are up-down counters

The sizes (`fanwal.disk.size`, `fanwal.segments`, `fanwal.cache.usage`,
`fanwal.cache.limit`, `fanwal.cursors.open`) are up-down counters, not gauges,
so the logs of a process sum to one series per set of attributes. Each log adds
its share and takes it back out when it is closed or dropped; a cursor's share
goes when the cursor is dropped. Counters keep their totals after a log closes,
and a log reopened in the same directory adds to the same series.
