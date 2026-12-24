use std::path::Path;

use super::*;
use crate::testing::TestCommit;

const CHUNK: usize = 32 << 10;
const SEGMENT: u64 = 4 * CHUNK as u64;

/// Small options that are valid in `format`.
fn options(format: Format) -> Options {
    Options {
        chunk_size: CHUNK,
        segment_size: SEGMENT,
        memory_limit: 2 * CHUNK,
        max_entry_size: 1000,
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

#[compio::test]
async fn the_builder_sets_each_option() {
    let commit = TestCommit::new(Path::new("/somewhere"));
    commit.commit(8);
    let built = Log::builder("/somewhere")
        .memory_limit(1)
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
        .commit(commit.clone());
    let options = &built.options;
    assert_eq!(built.dir, PathBuf::from("/somewhere"), "the directory");
    assert_eq!(
        (
            options.memory_limit,
            options.max_entry_size,
            options.prefetch,
            options.cursor_ttl,
            options.chunk_size,
            options.segment_size,
            options.recycle_segments,
        ),
        (1, 2, 3, Duration::from_secs(4), 5, 6, 7),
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
    let source = options.commit.as_ref().expect("a commit");
    assert_eq!(
        source.offset().await,
        Some(8),
        "the application's commit offset"
    );
    assert_eq!(commit.asked(), 1, "asked through the log's copy");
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
        memory_limit: 4 * BLOCK_SIZE,
        ..options(Format::V2)
    };
    assert!(options.validate().is_ok(), "two blocks make a chunk");
}

#[test]
fn segments_are_at_least_two_whole_chunks() {
    for segment_size in [CHUNK as u64, SEGMENT + 1, SEGMENT - 1, 0] {
        let options = Options {
            segment_size,
            ..options(Format::V2)
        };
        assert_eq!(refused(&options), "segment_size", "{segment_size} bytes");
    }
    let options = Options {
        segment_size: 2 * CHUNK as u64,
        max_entry_size: 100,
        ..options(Format::V2)
    };
    assert!(options.validate().is_ok(), "two chunks make a segment");
}

#[test]
fn the_memory_holds_at_least_two_chunks() {
    let options = Options {
        memory_limit: 2 * CHUNK - 1,
        ..options(Format::V2)
    };
    assert_eq!(refused(&options), "memory_limit", "under two chunks");
}

#[test]
fn a_v2_entry_framed_fits_in_a_quarter_segment() {
    let largest = (0..SEGMENT as usize)
        .rev()
        .find(|size| {
            Options {
                max_entry_size: *size,
                ..options(Format::V2)
            }
            .validate()
            .is_ok()
        })
        .expect("some entry size is valid");
    let framed = RecordWriter::max_encoded_len(largest + BATCH_HEADER_SIZE + 10) as u64;
    assert!(
        framed <= SEGMENT / 4,
        "the largest entry, {largest} bytes, frames into a quarter segment"
    );
    let refused_size = Options {
        max_entry_size: largest + 1,
        ..options(Format::V2)
    };
    assert_eq!(refused(&refused_size), "max_entry_size", "one byte more");
    let zero = Options {
        max_entry_size: 0,
        ..options(Format::V2)
    };
    assert_eq!(refused(&zero), "max_entry_size", "an entry of no bytes");
}

#[test]
fn a_v1_entry_with_its_header_fits_in_a_segment() {
    let header = fanwal_codec::v1::HEADER_SIZE;
    let fits = Options {
        max_entry_size: SEGMENT as usize - header,
        ..options(Format::V1)
    };
    assert!(
        fits.validate().is_ok(),
        "V1 takes an entry as large as a segment less its header"
    );
    let too_large = Options {
        max_entry_size: SEGMENT as usize - header + 1,
        ..options(Format::V1)
    };
    assert_eq!(refused(&too_large), "max_entry_size", "one byte more");
    let zero = Options {
        max_entry_size: 0,
        ..options(Format::V1)
    };
    assert_eq!(refused(&zero), "max_entry_size", "an entry of no bytes");
    let v2 = Options {
        format: Format::V2,
        requested_format: Some(Format::V2),
        ..fits
    };
    assert_eq!(refused(&v2), "max_entry_size", "V2 frames into a quarter");
}

#[test]
fn a_v1_segment_is_under_4_gib() {
    let chunk = 1 << 20;
    let at = |segment_size: u64| Options {
        chunk_size: chunk,
        segment_size,
        memory_limit: 2 * chunk,
        ..options(Format::V1)
    };
    let largest = u64::from(u32::MAX) / chunk as u64 * chunk as u64;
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
        max_entry_size: 0,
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
fn a_shared_cache_replaces_the_memory_limit() {
    let cache = Cache::new(4 * CHUNK);
    let shared = Options {
        memory_limit: 1,
        cache: Some(cache.clone()),
        ..options(Format::V2)
    };
    assert!(shared.validate().is_ok(), "memory_limit is ignored");
    assert_eq!(shared.cache_limit(), 4 * CHUNK);
    assert_eq!(shared.warm_chunks(), 4, "the whole cache is free");
    let too_small = Options {
        cache: Some(Cache::new(2 * CHUNK - 1)),
        ..options(Format::V2)
    };
    assert_eq!(refused(&too_small), "cache", "under two chunks");
    let own = options(Format::V2);
    assert_eq!(own.cache_limit(), 2 * CHUNK);
    assert_eq!(own.warm_chunks(), 2);
}
