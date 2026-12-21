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
