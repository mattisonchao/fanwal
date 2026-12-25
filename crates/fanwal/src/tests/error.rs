use super::*;

#[test]
fn direct_io_unsupported_is_an_invalid_io_mode() {
    let error = Error::from(SegmentError::DirectUnsupported {
        dir: PathBuf::from("/mnt/tmpfs"),
    });
    match error {
        Error::InvalidOption { name, reason } => {
            assert_eq!(name, "io_mode", "the setting to change");
            assert!(
                reason.contains("/mnt/tmpfs"),
                "names the directory: {reason}"
            );
        }
        other => panic!("an invalid option, not {other:?}"),
    }
}

#[test]
fn segment_io_errors_stay_io_errors() {
    let error = Error::from(SegmentError::Io(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "no",
    )));
    assert!(
        matches!(&error, Error::Io(inner) if inner.kind() == io::ErrorKind::PermissionDenied),
        "the kind is kept: {error:?}"
    );
}

#[test]
fn other_segment_errors_become_io_errors() {
    let error = Error::from(SegmentError::ReadOnly { base: 3 });
    assert!(
        matches!(&error, Error::Io(inner) if inner.to_string().contains("segment 3")),
        "the segment error is kept as the source: {error:?}"
    );
}

#[test]
fn io_errors_convert() {
    let error = Error::from(io::Error::from(io::ErrorKind::UnexpectedEof));
    assert!(matches!(error, Error::Io(_)), "{error:?}");
}

#[test]
fn a_duplicate_is_the_same_error() {
    let errors = [
        Error::Trimmed { first: 3 },
        Error::OutOfRange { head: 4 },
        Error::EntryTooLarge { size: 9, max: 8 },
        Error::BelowCommit { commit: 7 },
        Error::DiskFull,
        Error::Failed(Arc::new(io::Error::other("cause"))),
        Error::Closed,
        Error::NoRuntime,
        Error::InvalidOption {
            name: "chunk_size",
            reason: "too small".to_string(),
        },
        Error::Corrupt {
            segment: 5,
            position: 6,
        },
        Error::UnsupportedFormat {
            file: PathBuf::from("/wal/0.txn"),
        },
        Error::Io(io::Error::new(io::ErrorKind::StorageFull, "full")),
        Error::OutOfOrder {
            offset: 3,
            expected: 2,
        },
    ];
    for error in &errors {
        let copy = error.duplicate();
        assert_eq!(
            format!("{copy:?}"),
            format!("{error:?}"),
            "the same variant and fields"
        );
    }
    let Error::Io(io) = errors[11].duplicate() else {
        panic!("an I/O error stays one");
    };
    assert_eq!(io.kind(), io::ErrorKind::StorageFull, "the kind is kept");
    let (Error::Failed(cause), Error::Failed(copy)) = (&errors[5], errors[5].duplicate()) else {
        panic!("a failure stays one");
    };
    assert!(
        Arc::ptr_eq(cause, &copy),
        "a failure's copy shares its cause"
    );
}

#[test]
fn a_failure_shows_its_cause_as_its_source() {
    use std::error::Error as _;

    let error = Error::Failed(Arc::new(io::Error::other("the disk broke")));
    let source = error.source().expect("a failure has a source");
    assert_eq!(source.to_string(), "the disk broke", "the cause");
}

#[test]
fn the_cause_of_a_failure_is_the_io_error_itself() {
    let cause = Error::Io(io::Error::new(io::ErrorKind::BrokenPipe, "pipe")).into_cause();
    assert_eq!(
        cause.kind(),
        io::ErrorKind::BrokenPipe,
        "the I/O error as it is"
    );
    let again = Error::Failed(cause.clone()).into_cause();
    assert!(Arc::ptr_eq(&cause, &again), "a failure keeps its cause");
    let corrupt = Error::Corrupt {
        segment: 4,
        position: 8,
    }
    .into_cause();
    assert!(
        corrupt.to_string().contains("segment 4"),
        "any other error is wrapped: {corrupt}"
    );
}

#[test]
fn only_running_out_of_space_is_storage_full() {
    let full = Error::Io(io::Error::new(io::ErrorKind::StorageFull, "full"));
    assert!(full.is_storage_full(), "no space left");
    let other = Error::Io(io::Error::other("broken"));
    assert!(!other.is_storage_full(), "any other I/O error is not");
    assert!(!Error::DiskFull.is_storage_full(), "only an I/O error is");
}

#[test]
fn a_failed_write_shares_its_cause() {
    use std::error::Error as _;

    let cause = Arc::new(io::Error::other("eio"));
    let error = Error::WriteFailed(cause.clone());
    let Error::WriteFailed(copy) = error.duplicate() else {
        panic!("a failed write stays one");
    };
    assert!(Arc::ptr_eq(&cause, &copy), "a copy shares the cause");
    assert_eq!(
        error.source().expect("a source").to_string(),
        "eio",
        "the cause is the source"
    );
    assert!(
        Arc::ptr_eq(&cause, &error.into_cause()),
        "its cause, if it ever stops the log"
    );
}
