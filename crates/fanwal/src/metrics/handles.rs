use std::cell::Cell;
use std::time::Instant;

use crate::metrics::backend::{LocalCounter, LocalHistogram, LocalLatency, LocalUpDownCounter};

/// When a timed operation started, or `None` when its latency isn't
/// recorded and so no clock was read.
pub(crate) type Started = Option<Instant>;

/// A counter, or nothing for a log without metrics.
#[derive(Debug, Default)]
pub(crate) struct Counter(Option<LocalCounter>);

impl Counter {
    pub(crate) fn new(counter: Option<LocalCounter>) -> Counter {
        Counter(counter)
    }

    pub(crate) fn add(&self, value: u64) {
        if let Some(counter) = &self.0 {
            counter.add(value);
        }
    }
}

/// A log's share of an up-down counter. It remembers what it added, so it
/// can be restated with [`set`](Amount::set), and takes it all back out when
/// dropped.
#[derive(Debug, Default)]
pub(crate) struct Amount {
    counter: Option<LocalUpDownCounter>,
    value: Cell<i64>,
}

impl Amount {
    pub(crate) fn new(counter: Option<LocalUpDownCounter>) -> Amount {
        Amount {
            counter,
            value: Cell::new(0),
        }
    }

    pub(crate) fn add(&self, delta: i64) {
        if let Some(counter) = &self.counter {
            self.value.set(self.value.get() + delta);
            counter.add(delta);
        }
    }

    pub(crate) fn set(&self, value: i64) {
        self.add(value - self.value.get());
    }
}

impl Drop for Amount {
    fn drop(&mut self) {
        self.set(0);
    }
}

/// A histogram, or nothing.
#[derive(Debug, Default)]
pub(crate) struct Histogram(Option<LocalHistogram>);

impl Histogram {
    pub(crate) fn new(histogram: Option<LocalHistogram>) -> Histogram {
        Histogram(histogram)
    }

    pub(crate) fn record(&self, value: u64) {
        if let Some(histogram) = &self.0 {
            histogram.record(value);
        }
    }
}

/// A latency histogram, or nothing.
#[derive(Debug, Default)]
pub(crate) struct Latency(Option<LocalLatency>);

impl Latency {
    pub(crate) fn new(latency: Option<LocalLatency>) -> Latency {
        Latency(latency)
    }

    /// Reads the clock if this latency is recorded.
    pub(crate) fn start(&self) -> Started {
        self.0.as_ref().map(|_| crate::state::now())
    }

    /// Records the time since `started`, if the clock was read.
    pub(crate) fn finish(&self, started: Started) {
        if let (Some(latency), Some(started)) = (&self.0, started) {
            latency.record(crate::state::now().saturating_duration_since(started));
        }
    }
}

#[cfg(test)]
#[path = "../tests/metrics/handles.rs"]
mod tests;
