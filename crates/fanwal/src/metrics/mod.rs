//! The metrics a log exports through OpenTelemetry.
//!
//! A log records with [nanometer] handles, made when it opens from the meter
//! provider its builder was given and its attributes: `fanwal.log`, its
//! directory, then the caller's. Recording never allocates. A log opened
//! without a provider makes no handle: each record is a branch on `None`,
//! and no clock is read on behalf of a metric.
//!
//! Sizes (bytes on disk, segments, cache memory, open cursors) are up-down
//! counters: each log adds its share of a series and takes it back out when
//! it closes or is dropped, so the logs of a process sum to one series per
//! set of attributes.
//!
//! Without the `opentelemetry` feature, `off` stands in for nanometer with
//! handle types that have no values, so the code that records is the same
//! either way and does nothing.
//!
//! The metric names and what each says are in `skills/metrics/SKILL.md`.
//!
//! [nanometer]: https://docs.rs/nanometer

mod cache;
mod defs;
mod errors;
mod handles;
mod log_metrics;
mod meter;
#[cfg(not(feature = "opentelemetry"))]
mod off;
#[cfg(feature = "opentelemetry")]
mod otel;

#[cfg(not(feature = "opentelemetry"))]
use self::off as backend;
#[cfg(feature = "opentelemetry")]
use self::otel as backend;

pub(crate) use cache::LogCache;
#[cfg(feature = "opentelemetry")]
pub(crate) use defs::SCOPE;
pub(crate) use handles::{Amount, Counter, Histogram, Latency, Started};
pub(crate) use log_metrics::{LogMetrics, Trigger};
pub(crate) use meter::Meter;
