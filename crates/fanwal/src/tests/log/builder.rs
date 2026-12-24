use fanwal_cache::CHUNK_SIZE;

use super::*;

const CHUNK: usize = 32 << 10;
const SEGMENT: u64 = 4 * CHUNK as u64;

/// Small options that are valid in `format`.
fn options(format: Format) -> Options {
    Options {
        chunk_size: CHUNK,
        segment_size: SEGMENT,
        max_entry_size: Some(1000),
        format,
        requested_format: Some(format),
        ..Options::default()
    }
}

/// The name of the option `options` is refused for.
fn refused(options: &Options) -> &'static str {
    match options.validate() {
        Err(Error::InvalidOption { name, .. }) => name,
        other => panic!("{options:?} should be refused, got {other:?}"),
    }
}

#[test]
fn the_defaults_are_valid() {
    let options = Options::default();
    assert!(options.validate().is_ok(), "the defaults must open a log");
    assert_eq!(options.format, Format::V2, "a new log writes V2");
    assert_eq!(options.requested_format, None, "and an old one its own");
    assert_eq!(
        (options.initial_offset, options.initial_crc),
        (0, None),
        "a new log starts at 0, its chain from 0"
    );
    assert!(options.sync, "appends are durable by default");
    assert_eq!(options.io_mode, IoMode::Auto, "direct I/O where possible");
    assert!(
        Options {
            format: Format::V1,
            requested_format: Some(Format::V1),
            ..Options::default()
        }
        .validate()
        .is_ok(),
        "and in V1"
    );
}

#[test]
fn the_builder_sets_each_option() {
    let applied = CommitWatch::new(Some(8));
    let quorum = CommitWatch::new(Some(11));
    let built = Log::builder("/somewhere")
        .buffer(&crate::testing::own_buffer(1))
        .max_entry_size(2)
        .prefetch(3)
        .cursor_ttl(Duration::from_secs(4))
        .chunk_size(5)
        .segment_size(6)
        .recycle_segments(7)
        .io_mode(IoMode::Buffered)
        .sync(false)
        .format(Format::V1)
        .initial_offset(9)
        .initial_crc(10)
        .commit_watch(&applied)
        .quorum_commit_watch(&quorum);
    let options = &built.options;
    assert_eq!(built.dir, PathBuf::from("/somewhere"), "the directory");
    assert_eq!(
        (
            options.buffer.as_ref().map(Buffer::used),
            options.max_entry_size,
            options.prefetch,
            options.cursor_ttl,
            options.chunk_size,
            options.segment_size,
            options.recycle_segments,
        ),
        (Some(0), Some(2), 3, Duration::from_secs(4), 5, 6, 7),
        "each setter sets its own option"
    );
    assert_eq!(options.io_mode, IoMode::Buffered, "the I/O mode");
    assert!(!options.sync, "sync off");
    assert_eq!(options.format, Format::V1, "the format");
    assert_eq!(options.requested_format, Some(Format::V1), "asked for");
    assert_eq!(
        (options.initial_offset, options.initial_crc),
        (9, Some(10)),
        "the creation parameters"
    );
    let watched = |watch: Option<&CommitWatch>| watch.and_then(CommitWatch::get);
    assert_eq!(
        (
            watched(options.commit_watch.as_ref()),
            watched(options.quorum_commit_watch.as_ref())
        ),
        (Some(8), Some(11)),
        "the watches"
    );
}

#[test]
fn chunks_are_whole_blocks() {
    for chunk_size in [0, 1000, BLOCK_SIZE + 1, BLOCK_SIZE / 2] {
        let options = Options {
            chunk_size,
            ..options(Format::V2)
        };
        assert_eq!(refused(&options), "chunk_size", "{chunk_size} bytes");
    }
    let options = Options {
        chunk_size: 2 * BLOCK_SIZE,
        segment_size: 4 * 2 * BLOCK_SIZE as u64,
        ..options(Format::V2)
    };
    assert!(options.validate().is_ok(), "two blocks make a chunk");
}

#[test]
fn segments_are_whole_blocks_and_at_least_two() {
    let block = BLOCK_SIZE as u64;
    for segment_size in [block, 2 * block + 1, 3 * block - 1, 0, 1000] {
        let options = Options {
            segment_size,
            ..options(Format::V2)
        };
        assert_eq!(refused(&options), "segment_size", "{segment_size} bytes");
    }
    for segment_size in [2 * block, 3 * block, 9 * block] {
        let options = Options {
            segment_size,
            chunk_size: CHUNK_SIZE,
            ..options(Format::V2)
        };
        assert!(
            options.validate().is_ok(),
            "{segment_size} bytes: not a whole number of chunks is fine"
        );
    }
}

#[test]
fn a_segments_last_chunk_may_be_shorter() {
    let options = Options {
        segment_size: 9 * BLOCK_SIZE as u64,
        chunk_size: CHUNK_SIZE,
        ..Options::default()
    };
    assert_eq!(options.chunk_len(0), CHUNK_SIZE);
    assert_eq!(options.chunk_len(1), BLOCK_SIZE, "the ninth block alone");
    assert_eq!(options.chunk_len(2), 0, "past the segment");
    let small = Options {
        segment_size: 2 * BLOCK_SIZE as u64,
        ..options
    };
    assert_eq!(
        small.chunk_len(0),
        2 * BLOCK_SIZE,
        "a segment under a chunk"
    );
}

#[test]
fn a_v2_entry_takes_about_a_segment() {
    for segment_size in [SEGMENT, 2 * BLOCK_SIZE as u64, 64 << 20] {
        let options = Options {
            segment_size,
            max_entry_size: None,
            ..options(Format::V2)
        };
        let largest = options.largest_entry(Format::V2);
        let framed = RecordWriter::max_encoded_len(largest + BATCH_HEADER_SIZE + 10) as u64;
        assert!(framed <= segment_size, "{largest} frames into the segment");
        let blocks = segment_size / BLOCK_SIZE as u64;
        assert!(
            largest as u64 + 12 * blocks + 64 >= segment_size,
            "{largest} is about all of {segment_size}"
        );
        assert_eq!(options.max_entry(), largest, "no cap: the largest");
        let capped = Options {
            max_entry_size: Some(largest),
            ..options.clone()
        };
        assert!(capped.validate().is_ok(), "a cap of the largest");
        let over = Options {
            max_entry_size: Some(largest + 1),
            ..options.clone()
        };
        assert_eq!(refused(&over), "max_entry_size", "one byte more");
    }
    let zero = Options {
        max_entry_size: Some(0),
        ..options(Format::V2)
    };
    assert_eq!(refused(&zero), "max_entry_size", "an entry of no bytes");
}

#[test]
fn a_v1_entry_with_its_header_fits_in_a_segment() {
    let header = fanwal_codec::v1::HEADER_SIZE;
    let fits = Options {
        max_entry_size: Some(SEGMENT as usize - header),
        ..options(Format::V1)
    };
    assert!(
        fits.validate().is_ok(),
        "V1 takes an entry as large as a segment less its header"
    );
    assert_eq!(fits.max_entry(), SEGMENT as usize - header);
    let uncapped = Options {
        max_entry_size: None,
        ..options(Format::V1)
    };
    assert_eq!(
        uncapped.max_entry(),
        SEGMENT as usize - header,
        "the default"
    );
    let too_large = Options {
        max_entry_size: Some(SEGMENT as usize - header + 1),
        ..options(Format::V1)
    };
    assert_eq!(refused(&too_large), "max_entry_size", "one byte more");
    let zero = Options {
        max_entry_size: Some(0),
        ..options(Format::V1)
    };
    assert_eq!(refused(&zero), "max_entry_size", "an entry of no bytes");
    let v2 = Options {
        format: Format::V2,
        requested_format: Some(Format::V2),
        ..fits
    };
    assert_eq!(refused(&v2), "max_entry_size", "V2 frames its blocks");
}

#[test]
fn a_cap_lowers_the_largest_entry() {
    let capped = Options {
        max_entry_size: Some(100),
        ..options(Format::V2)
    };
    assert_eq!(capped.max_entry(), 100);
}

#[test]
fn a_v1_segment_is_under_4_gib() {
    let at = |segment_size: u64| Options {
        segment_size,
        chunk_size: CHUNK_SIZE,
        ..options(Format::V1)
    };
    let block = BLOCK_SIZE as u64;
    let largest = u64::from(u32::MAX) / block * block;
    assert!(at(largest).validate().is_ok(), "just under 4 GiB");
    assert_eq!(refused(&at(1 << 32)), "segment_size", "4 GiB");
    assert!(
        Options {
            format: Format::V2,
            requested_format: Some(Format::V2),
            ..at(1 << 32)
        }
        .validate()
        .is_ok(),
        "V2 segments may be larger"
    );
}

#[test]
fn the_general_checks_come_before_the_format_checks() {
    let options = Options {
        chunk_size: 1000,
        max_entry_size: Some(0),
        ..options(Format::V1)
    };
    assert_eq!(
        refused(&options),
        "chunk_size",
        "the first problem is named"
    );
}

#[cfg(feature = "opentelemetry")]
#[compio::test]
async fn a_log_records_through_its_meter_provider() {
    use opentelemetry::KeyValue;

    use crate::testing::{append_all, builder, read_all, temp_dir};

    let provider = opentelemetry_sdk::metrics::SdkMeterProvider::default();
    let dir = temp_dir();
    let built = builder(dir.path())
        .meter_provider(&provider)
        .metric_attributes(&[KeyValue::new("shard", "7")]);
    assert!(built.options.meter.is_some(), "the provider's meter");
    assert_eq!(
        built.options.metric_attributes,
        [KeyValue::new("shard", "7")],
        "the caller's attributes"
    );
    let log = built.open().await.expect("opens");
    append_all(&log, 0..300).await;
    read_all(&log, 0, 300).await;
    log.close().await.expect("closes");
    let log = builder(dir.path())
        .meter_provider(&provider)
        .open()
        .await
        .expect("reopens, recording its recovery");
    read_all(&log, 0, 300).await;
    log.close().await.expect("closes");
}

#[test]
fn a_buffer_is_kept_and_counted_to_warm_the_cache() {
    let buffer = crate::testing::own_buffer(4 * CHUNK);
    let mut given = Options {
        buffer: Some(buffer.clone()),
        ..options(Format::V2)
    };
    assert_eq!(given.warm_chunks(), 4, "the whole buffer is free");
    assert_eq!(given.buffer().inner().min(), 4 * CHUNK, "the one given");
    let mut own = options(Format::V2);
    assert_eq!(own.warm_chunks(), 2048, "64 MiB of its own, in chunks");
    let made = own.buffer();
    assert!(own.buffer.is_some(), "made once and kept");
    assert_eq!(made.inner().permits().limit(), 64 << 20);
    let tiny = Options {
        buffer: Some(
            Buffer::builder(&Permits::new(0))
                .min(0)
                .build()
                .expect("zero"),
        ),
        ..options(Format::V2)
    };
    assert_eq!(tiny.warm_chunks(), 2, "at least two");
}
