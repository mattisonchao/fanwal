use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use super::*;

/// One error of each kind, with the `error.type` it is counted under.
fn every_kind() -> Vec<(Error, &'static str)> {
    vec![
        (Error::Trimmed { first: 1 }, "trimmed"),
        (Error::OutOfRange { head: 1 }, "out_of_range"),
        (Error::EntryTooLarge { size: 2, max: 1 }, "entry_too_large"),
        (Error::Failed(Arc::new(io::Error::other("disk"))), "failed"),
        (Error::Closed, "closed"),
        (Error::NoRuntime, "no_runtime"),
        (
            Error::InvalidOption {
                name: "chunk_size",
                reason: String::new(),
            },
            "invalid_option",
        ),
        (
            Error::Corrupt {
                segment: 0,
                position: 0,
            },
            "corrupt",
        ),
        (Error::Io(io::Error::other("disk")), "io"),
        (
            Error::UnsupportedFormat {
                file: PathBuf::from("0.txn"),
            },
            "unsupported_format",
        ),
        (Error::BelowCommit { commit: 1 }, "below_commit"),
        (
            Error::OutOfOrder {
                offset: 2,
                expected: 1,
            },
            "out_of_order",
        ),
        (Error::DiskFull, "disk_full"),
        (
            Error::WriteFailed(Arc::new(io::Error::other("disk"))),
            "write_failed",
        ),
    ]
}

#[test]
fn each_kind_of_error_has_its_own_type() {
    let kinds = every_kind();
    assert_eq!(kinds.len(), ERROR_TYPES.len(), "one type per kind of error");
    for (error, name) in &kinds {
        assert_eq!(
            ERROR_TYPES[error_type(error)],
            *name,
            "{error:?} is counted as {name}"
        );
    }
}

#[test]
fn the_types_are_distinct() {
    for (at, name) in ERROR_TYPES.iter().enumerate() {
        assert!(
            !ERROR_TYPES[at + 1..].contains(name),
            "{name} names one kind of error only"
        );
    }
}

#[test]
fn counting_without_a_provider_records_nothing() {
    let errors = Errors::new(&Meter::default(), &crate::metrics::defs::APPEND_ERRORS);
    for (error, _) in every_kind() {
        errors.count(&error);
    }
    assert!(
        errors
            .0
            .iter()
            .all(|counter| format!("{counter:?}") == "Counter(None)"),
        "a log without a provider makes no counter"
    );
}
