use opentelemetry::Value;
use opentelemetry_sdk::metrics::SdkMeterProvider;

use super::*;
use crate::metrics::SCOPE;

fn scope(extra: &[KeyValue]) -> Scope {
    let provider = SdkMeterProvider::default();
    Scope::new(
        nanometer::Meter::new(&provider, SCOPE),
        Path::new("/data/wal"),
        extra,
    )
}

fn pairs(attributes: &[KeyValue]) -> Vec<(String, Value)> {
    attributes
        .iter()
        .map(|kv| (kv.key.to_string(), kv.value.clone()))
        .collect()
}

#[test]
fn the_log_is_named_first_then_the_callers_attributes() {
    let scope = scope(&[KeyValue::new("shard", "7")]);
    assert_eq!(
        pairs(&scope.attributes(&[])),
        [
            (LOG.to_string(), Value::from("/data/wal")),
            ("shard".to_string(), Value::from("7")),
        ],
        "fanwal.log, the directory, comes first"
    );
}

#[test]
fn a_handles_own_attributes_come_last() {
    let scope = scope(&[]);
    assert_eq!(
        pairs(&scope.attributes(&[("error.type", "io")])),
        [
            (LOG.to_string(), Value::from("/data/wal")),
            ("error.type".to_string(), Value::from("io")),
        ],
        "the series' own attribute after the log's"
    );
}

#[test]
fn the_caller_may_name_the_log() {
    let scope = scope(&[KeyValue::new(LOG, "orders")]);
    let attributes = scope.attributes(&[]);
    let last = attributes
        .iter()
        .rev()
        .find(|kv| kv.key.as_str() == LOG)
        .expect("fanwal.log");
    assert_eq!(
        last.value,
        Value::from("orders"),
        "the caller's value comes after the directory, so it wins"
    );
}
