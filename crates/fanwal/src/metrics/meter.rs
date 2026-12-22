use std::path::Path;

use crate::log::Options;
use crate::metrics::backend::Scope;
use crate::metrics::defs::Def;
use crate::metrics::{Amount, Counter, Histogram, Latency};

/// Makes a log's metric handles, with its attributes. Without a meter
/// provider every handle it makes is empty.
#[derive(Debug, Default)]
pub(crate) struct Meter {
    scope: Option<Scope>,
}

impl Meter {
    /// The meter of the log in `dir`, from the provider in `options`, if
    /// any.
    #[cfg(feature = "opentelemetry")]
    pub(crate) fn new(dir: &Path, options: &Options) -> Meter {
        Meter {
            scope: options
                .meter
                .clone()
                .map(|meter| Scope::new(meter, dir, &options.metric_attributes)),
        }
    }

    /// A meter that makes empty handles: without the `opentelemetry`
    /// feature there is no provider to record with.
    #[cfg(not(feature = "opentelemetry"))]
    pub(crate) fn new(_dir: &Path, _options: &Options) -> Meter {
        Meter::default()
    }

    /// A counter carrying the log's attributes and `extra`.
    pub(crate) fn counter(&self, def: &Def, extra: &[(&'static str, &'static str)]) -> Counter {
        Counter::new(self.scope.as_ref().map(|scope| scope.counter(def, extra)))
    }

    pub(crate) fn amount(&self, def: &Def) -> Amount {
        Amount::new(self.scope.as_ref().map(|scope| scope.up_down_counter(def)))
    }

    pub(crate) fn histogram(&self, def: &Def) -> Histogram {
        Histogram::new(self.scope.as_ref().map(|scope| scope.histogram(def)))
    }

    pub(crate) fn latency(&self, def: &Def) -> Latency {
        Latency::new(self.scope.as_ref().map(|scope| scope.latency(def)))
    }
}

#[cfg(test)]
#[path = "../tests/metrics/meter.rs"]
mod tests;
