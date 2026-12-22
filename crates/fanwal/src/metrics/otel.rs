//! The metrics backend with the `opentelemetry` feature: nanometer.

use std::path::Path;

use nanometer::{CounterDef, HistogramDef, LatencyDef, UpDownCounterDef};
pub(crate) use nanometer::{LocalCounter, LocalHistogram, LocalLatency, LocalUpDownCounter};
use opentelemetry::KeyValue;

use crate::metrics::defs::{Def, LOG};

/// A log's nanometer meter and the attributes every one of its series
/// carries.
#[derive(Debug)]
pub(crate) struct Scope {
    meter: nanometer::Meter,
    attributes: Vec<KeyValue>,
}

impl Scope {
    /// The scope of the log in `dir`: `fanwal.log` first, then `extra`, so
    /// that the caller's value of a key it repeats wins.
    pub(crate) fn new(meter: nanometer::Meter, dir: &Path, extra: &[KeyValue]) -> Scope {
        let mut attributes = Vec::with_capacity(1 + extra.len());
        attributes.push(KeyValue::new(LOG, dir.display().to_string()));
        attributes.extend_from_slice(extra);
        Scope { meter, attributes }
    }

    /// The log's attributes followed by `extra`.
    fn attributes(&self, extra: &[(&'static str, &'static str)]) -> Vec<KeyValue> {
        let mut attributes = self.attributes.clone();
        attributes.extend(extra.iter().map(|(key, value)| KeyValue::new(*key, *value)));
        attributes
    }

    pub(crate) fn counter(
        &self,
        def: &Def,
        extra: &[(&'static str, &'static str)],
    ) -> LocalCounter {
        let def = CounterDef::new(def.name)
            .unit(def.unit)
            .description(def.description);
        self.meter.counter(def, &self.attributes(extra))
    }

    pub(crate) fn up_down_counter(&self, def: &Def) -> LocalUpDownCounter {
        let def = UpDownCounterDef::new(def.name)
            .unit(def.unit)
            .description(def.description);
        self.meter.up_down_counter(def, &self.attributes(&[]))
    }

    /// A histogram of counts of things, with nanometer's buckets for them.
    pub(crate) fn histogram(&self, def: &Def) -> LocalHistogram {
        let def = HistogramDef::counts(def.name)
            .unit(def.unit)
            .description(def.description);
        self.meter.histogram(def, &self.attributes(&[]))
    }

    pub(crate) fn latency(&self, def: &Def) -> LocalLatency {
        let def = LatencyDef::new(def.name).description(def.description);
        self.meter.latency(def, &self.attributes(&[]))
    }
}

#[cfg(test)]
#[path = "../tests/metrics/otel.rs"]
mod tests;
