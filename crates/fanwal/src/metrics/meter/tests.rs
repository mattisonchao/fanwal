use super::*;
use crate::metrics::defs::{APPEND_DURATION, APPEND_ENTRIES, CURSOR_LAG, SEGMENTS};

#[test]
fn a_log_without_a_provider_makes_empty_handles() {
    let meter = Meter::new(Path::new("/wal"), &Options::default());
    assert!(meter.scope.is_none(), "no provider, no scope");
    assert_eq!(
        format!("{:?}", meter.counter(&APPEND_ENTRIES, &[])),
        "Counter(None)",
        "an empty counter"
    );
    assert!(
        meter.latency(&APPEND_DURATION).start().is_none(),
        "an empty latency reads no clock"
    );
    assert_eq!(
        format!("{:?}", meter.histogram(&CURSOR_LAG)),
        "Histogram(None)",
        "an empty histogram"
    );
    let amount = meter.amount(&SEGMENTS);
    amount.set(3);
    assert!(
        format!("{amount:?}").starts_with("Amount { counter: None"),
        "an empty amount: {amount:?}"
    );
}

#[cfg(feature = "opentelemetry")]
#[test]
fn a_log_with_a_provider_makes_handles() {
    let provider = opentelemetry_sdk::metrics::SdkMeterProvider::default();
    let options = Options {
        meter: Some(nanometer::Meter::new(&provider, crate::metrics::SCOPE)),
        ..Options::default()
    };
    let meter = Meter::new(Path::new("/wal"), &options);
    assert!(meter.scope.is_some(), "a provider gives a scope");
    assert_ne!(
        format!("{:?}", meter.counter(&APPEND_ENTRIES, &[])),
        "Counter(None)",
        "and real handles"
    );
    assert!(
        meter.latency(&APPEND_DURATION).start().is_some(),
        "a recorded latency reads the clock"
    );
}
