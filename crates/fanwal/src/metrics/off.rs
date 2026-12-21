//! The metrics backend without the `opentelemetry` feature: types with no
//! values. No [`Scope`] can be made, so every handle is `None` and every
//! record is a branch that is never taken.

use crate::metrics::defs::Def;

/// A meter that cannot exist.
#[derive(Debug)]
pub(crate) enum Scope {}

/// A counter that cannot exist.
#[derive(Debug)]
pub(crate) enum LocalCounter {}

/// An up-down counter that cannot exist.
#[derive(Debug)]
pub(crate) enum LocalUpDownCounter {}

/// A histogram that cannot exist.
#[derive(Debug)]
pub(crate) enum LocalHistogram {}

/// A latency histogram that cannot exist.
#[derive(Debug)]
pub(crate) enum LocalLatency {}

impl Scope {
    pub(crate) fn counter(&self, _: &Def, _: &[(&'static str, &'static str)]) -> LocalCounter {
        match *self {}
    }

    pub(crate) fn up_down_counter(&self, _: &Def) -> LocalUpDownCounter {
        match *self {}
    }

    pub(crate) fn histogram(&self, _: &Def) -> LocalHistogram {
        match *self {}
    }

    pub(crate) fn latency(&self, _: &Def) -> LocalLatency {
        match *self {}
    }
}

impl LocalCounter {
    pub(crate) fn add(&self, _: u64) {
        match *self {}
    }
}

impl LocalUpDownCounter {
    pub(crate) fn add(&self, _: i64) {
        match *self {}
    }
}

impl LocalHistogram {
    pub(crate) fn record(&self, _: u64) {
        match *self {}
    }
}

impl LocalLatency {
    pub(crate) fn record(&self, _: std::time::Duration) {
        match *self {}
    }
}
