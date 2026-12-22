use super::*;

#[test]
fn handles_without_a_provider_record_nothing() {
    let counter = Counter::new(None);
    counter.add(5);
    assert!(counter.0.is_none(), "no counter to add to");

    let amount = Amount::new(None);
    amount.add(7);
    amount.set(11);
    assert_eq!(
        amount.value.get(),
        0,
        "nothing is remembered without a counter"
    );

    let histogram = Histogram::new(None);
    histogram.record(3);
    assert!(histogram.0.is_none(), "no histogram to record in");
}

#[test]
fn a_latency_without_a_provider_reads_no_clock() {
    let latency = Latency::new(None);
    let started = latency.start();
    assert!(
        started.is_none(),
        "no clock is read for a latency nobody records"
    );
    latency.finish(started);
    latency.finish(Some(Instant::now()));
}

#[test]
fn the_defaults_are_empty() {
    assert!(Counter::default().0.is_none(), "a default counter");
    assert!(Histogram::default().0.is_none(), "a default histogram");
    assert!(Latency::default().start().is_none(), "a default latency");
    let amount = Amount::default();
    amount.add(1);
    assert_eq!(amount.value.get(), 0, "a default amount");
}

#[cfg(feature = "opentelemetry")]
#[test]
fn handles_with_a_provider_record() {
    use std::path::Path;

    use crate::log::Options;
    use crate::metrics::Meter;
    use crate::metrics::defs::{APPEND_BATCH_ENTRIES, APPEND_DURATION, APPEND_ENTRIES, SEGMENTS};

    let provider = opentelemetry_sdk::metrics::SdkMeterProvider::default();
    let options = Options {
        meter: Some(nanometer::Meter::new(&provider, crate::metrics::SCOPE)),
        ..Options::default()
    };
    let meter = Meter::new(Path::new("/wal"), &options);

    let counter = meter.counter(&APPEND_ENTRIES, &[]);
    assert!(counter.0.is_some(), "a counter to add to");
    counter.add(5);

    let amount = meter.amount(&SEGMENTS);
    amount.add(3);
    assert_eq!(amount.value.get(), 3, "the amount remembers what it added");
    amount.set(1);
    assert_eq!(amount.value.get(), 1, "and is restated");
    amount.add(-1);
    assert_eq!(amount.value.get(), 0, "and taken back out");
    drop(amount);

    let histogram = meter.histogram(&APPEND_BATCH_ENTRIES);
    assert!(histogram.0.is_some(), "a histogram to record in");
    histogram.record(3);

    let latency = meter.latency(&APPEND_DURATION);
    let started = latency.start();
    assert!(started.is_some(), "a recorded latency reads the clock");
    latency.finish(started);
    latency.finish(None);
}
