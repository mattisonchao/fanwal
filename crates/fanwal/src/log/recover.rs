use std::collections::VecDeque;
use std::path::Path;

use fanwal_codec::v0;
use fanwal_codec::v1;
use fanwal_codec::{RecordWriter, decode_batch, log_number};
use fanwal_segment::{
    AnySegment, Segment, SegmentReader, read_index_file, remove_file_if_exists, v1_index_path,
    write_index_file, write_index_file_durable,
};

use crate::error::Error;
use crate::log::{Format, Options};
use crate::metrics::LogMetrics;
use crate::read::{Scanner, V1Scan, V1Scanner};
use crate::state::{IndexPoint, SegmentInfo};
use crate::write::Resume;

/// The segment being written, as recovery leaves it.
pub(crate) struct Recovered {
    pub(crate) segment: AnySegment,
    pub(crate) info: SegmentInfo,
    pub(crate) last_offset: Option<u64>,
    /// The bytes after the last intact entry that recovery discarded and
    /// zeroed.
    pub(crate) dropped: u64,
    /// The last chunks read, to warm the cache.
    pub(crate) kept: VecDeque<(u64, Vec<u8>)>,
    pub(crate) resume: Resume,
}

impl Recovered {
    /// The offset the next entry gets.
    pub(crate) fn head(&self) -> u64 {
        self.last_offset
            .map_or(self.segment.base_offset(), |last| last + 1)
    }
}

/// What recovery may discard of the last segment: with a quorum watch, a
/// damaged tail that starts past the quorum commit offset, read once when
/// the log opens. Without one, nothing.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Barrier(Option<Option<u64>>);

impl Barrier {
    /// The barrier of a quorum commit offset, `None` when nothing is
    /// committed.
    pub(crate) fn at(quorum: Option<u64>) -> Barrier {
        Barrier(Some(quorum))
    }

    /// Whether a damaged tail starting at the entry with `offset` may go.
    pub(crate) fn may_discard(self, offset: u64) -> bool {
        self.0
            .is_some_and(|quorum| quorum.is_none_or(|quorum| offset > quorum))
    }
}

/// A sealed V1 segment, its index read or rebuilt.
pub(crate) struct SealedV1 {
    pub(crate) info: SegmentInfo,
    pub(crate) last_crc: u32,
    /// The offset after its last entry.
    pub(crate) head: u64,
}

/// Why a sealed V1 segment can't be read.
pub(crate) enum SealedError {
    /// It holds no entry.
    Empty,
    Failed(Error),
}

impl From<Error> for SealedError {
    fn from(error: Error) -> SealedError {
        SealedError::Failed(error)
    }
}

/// Reads the index of the sealed V1 segment with `base`, or rebuilds it
/// from the segment (and writes it back) when it is missing or damaged,
/// then checks the last record.
pub(crate) async fn load_sealed_v1(
    dir: &Path,
    base: u64,
    options: &Options,
    direct: bool,
    metrics: &LogMetrics,
) -> Result<SealedV1, SealedError> {
    let info = SegmentInfo::sealed(Format::V1);
    load_sealed(dir, info, base, options, direct, metrics).await
}

/// The same for a segment of the format before V1 (`.txn`). Its index has
/// no CRC and its records none either: a rebuild ends at the first record
/// that doesn't fit, as the Go WAL's does.
pub(crate) async fn load_sealed_v0(
    dir: &Path,
    base: u64,
    options: &Options,
    direct: bool,
    metrics: &LogMetrics,
) -> Result<SealedV1, SealedError> {
    let info = SegmentInfo::sealed_v0();
    load_sealed(dir, info, base, options, direct, metrics).await
}

async fn load_sealed(
    dir: &Path,
    mut info: SegmentInfo,
    base: u64,
    options: &Options,
    direct: bool,
    metrics: &LogMetrics,
) -> Result<SealedV1, SealedError> {
    let v0 = info.v0;
    let reader = SegmentReader::open(&info.segment_path(dir, base), direct)
        .await
        .map_err(Error::from)?;
    let limit = reader.file_len().await.map_err(Error::from)?;
    let index_path = info.index_path(dir, base).expect("a V1 or V0 segment");
    let stored = read_index_file(&index_path).await.map_err(Error::Io)?;
    let decoded = stored.as_deref().map(|file| {
        if v0 {
            v0::decode_index(file)
        } else {
            v1::decode_index(file)
        }
    });
    let positions = match decoded {
        Some(Ok(positions)) => positions.to_vec(),
        _ => {
            let scanner = V1Scanner::new(reader.clone(), options.chunk_size, limit, 0, base, 0);
            let mut scanner = if v0 { scanner.v0() } else { scanner };
            let mut positions = Vec::new();
            loop {
                match scanner.next().await? {
                    V1Scan::Record(record) => {
                        positions.extend_from_slice(&position_bytes(base, record.position)?);
                    }
                    V1Scan::End => break,
                    V1Scan::Bad if v0 => break,
                    V1Scan::Bad => {
                        return Err(SealedError::Failed(Error::Corrupt {
                            segment: base,
                            position: scanner.position(),
                        }));
                    }
                }
            }
            let (reads, bytes) = scanner.reads();
            metrics.disk_read(reads, bytes);
            if positions.is_empty() {
                return Err(SealedError::Empty);
            }
            // As the format has it, a failed write leaves the index to be
            // rebuilt again next time.
            let _ = if v0 {
                write_index_file_durable(&index_path, v0::encode_index(&positions)).await
            } else {
                write_index_file(&index_path, v1::encode_index(&positions)).await
            };
            positions
        }
    };
    let count = positions.len() / 4;
    let last_position = v1::index_position(&positions, count - 1).expect("a last entry");
    let last_offset = base + count as u64 - 1;
    let scanner = V1Scanner::new(
        reader.clone(),
        options.chunk_size,
        limit,
        last_position.into(),
        last_offset,
        0,
    );
    let mut scanner = if v0 { scanner.v0() } else { scanner };
    let next = scanner.next().await?;
    let (reads, bytes) = scanner.reads();
    metrics.disk_read(reads, bytes);
    let V1Scan::Record(last) = next else {
        return Err(SealedError::Failed(Error::Corrupt {
            segment: base,
            position: last_position.into(),
        }));
    };
    info.reader = Some(reader);
    for (offset, position) in (base..).zip(positions.as_chunks::<4>().0) {
        let position = u32::from_be_bytes(*position);
        info.add_point(IndexPoint {
            first_offset: offset,
            position: position.into(),
            crc: 0,
        });
    }
    Ok(SealedV1 {
        info,
        last_crc: last.crc,
        head: last_offset + 1,
    })
}

fn position_bytes(base: u64, position: u64) -> Result<[u8; 4], Error> {
    u32::try_from(position)
        .map(u32::to_be_bytes)
        .map_err(|_| Error::Corrupt {
            segment: base,
            position,
        })
}

/// Opens the V1 segment with `base` to write it, recovering it past
/// `barrier` (or, with `existing` `None`, creates it): removes its stale
/// index, scans it to where its data ends, the chain starting from `seed`,
/// and zeroes a discarded damaged tail.
pub(crate) async fn recover_v1(
    dir: &Path,
    base: u64,
    seed: u32,
    existing: Option<Barrier>,
    options: &Options,
    direct: bool,
    metrics: &LogMetrics,
) -> Result<Recovered, Error> {
    let path = Format::V1.segment_path(dir, base);
    let size = options.segment_size;
    let len = Format::V1.file_len(size);
    let mut segment = if existing.is_some() {
        remove_file_if_exists(&v1_index_path(dir, base)).await?;
        AnySegment::open(&path, base, len, direct, options.sync).await?
    } else {
        AnySegment::create(dir, &path, base, len, direct, options.sync, None).await?
    };
    let mut info = SegmentInfo::sealed(Format::V1);
    info.reader = Some(segment.reader());
    info.active = true;
    let mut positions = Vec::new();
    let mut chain = seed;
    let mut last_offset = None;
    let mut end = 0;
    let mut dropped = 0;
    let mut kept = VecDeque::new();
    if let Some(barrier) = existing {
        let keep = options.warm_chunks();
        // Where its data may end: the segment size, or further in a file
        // written with a larger one (a V1 file is a byte past its data).
        let extent = size.max(segment.reader().file_len().await?.saturating_sub(1));
        let mut scanner =
            V1Scanner::new(segment.reader(), options.chunk_size, extent, 0, base, keep);
        loop {
            match scanner.next().await? {
                V1Scan::Record(record) => {
                    positions.extend_from_slice(&position_bytes(base, record.position)?);
                    info.add_point(IndexPoint {
                        first_offset: record.offset,
                        position: record.position,
                        crc: record.previous,
                    });
                    chain = record.crc;
                    last_offset = Some(record.offset);
                }
                V1Scan::End => break,
                V1Scan::Bad => {
                    if !barrier.may_discard(scanner.offset()) {
                        return Err(Error::Corrupt {
                            segment: base,
                            position: scanner.position(),
                        });
                    }
                    break;
                }
            }
        }
        end = scanner.position();
        let (reads, bytes) = scanner.reads();
        metrics.disk_read(reads, bytes);
        // Data left after the end (a discarded record, or records after
        // it) would read as entries once new records reach it: zero it.
        let slot = usize::try_from((extent - end).min(v1::HEADER_SIZE as u64)).expect("small");
        let after = scanner.fill(slot).await?;
        if after.iter().take(slot).any(|byte| *byte != 0) {
            let zeros = usize::try_from(extent - end).expect("a V1 segment fits in memory");
            segment.truncate(end, zeros, last_offset).await?;
            dropped = extent - end;
        }
        kept = scanner.take_kept();
    }
    segment.restore(end, last_offset).await?;
    info.written = end;
    Ok(Recovered {
        segment,
        info,
        last_offset,
        dropped,
        kept,
        resume: Resume {
            format: Format::V1,
            record: RecordWriter::new(log_number(base)),
            chain,
            positions,
        },
    })
}

/// Opens the V2 segment with `base` to write it, recovering it past
/// `barrier` (or, with `existing` `None`, creates it): scans it to where
/// its data ends, and zeroes a discarded damaged tail.
pub(crate) async fn recover_v2(
    dir: &Path,
    base: u64,
    existing: Option<Barrier>,
    options: &Options,
    direct: bool,
    metrics: &LogMetrics,
) -> Result<Recovered, Error> {
    let path = Format::V2.segment_path(dir, base);
    let size = options.segment_size;
    let mut segment = if existing.is_some() {
        AnySegment::open(&path, base, size, direct, options.sync).await?
    } else {
        AnySegment::create(dir, &path, base, size, direct, options.sync, None).await?
    };
    let mut info = SegmentInfo::sealed(Format::V2);
    info.reader = Some(segment.reader());
    info.active = true;
    let mut last_offset = None;
    let mut kept = VecDeque::new();
    let mut end = (0, IndexPoint::start(base).crc);
    let mut dropped = 0;
    if let Some(barrier) = existing {
        let keep = options.warm_chunks();
        // Where its data may end: the segment size, or further in a file
        // written with a larger one.
        let extent = size.max(segment.reader().file_len().await?);
        let mut scanner = Scanner::new(
            segment.reader(),
            base,
            options.chunk_size,
            extent,
            IndexPoint::start(base),
            keep,
        );
        let mut expected = base;
        while let Some(record) = scanner.next_record().await? {
            let corrupt = Error::Corrupt {
                segment: base,
                position: record.start.position,
            };
            let batch = decode_batch(&record.payload).map_err(|_| corrupt)?;
            if batch.first_offset != expected || batch.entries.is_empty() {
                return Err(Error::Corrupt {
                    segment: base,
                    position: record.start.position,
                });
            }
            let mut point = record.start;
            point.first_offset = batch.first_offset;
            info.add_point(point);
            expected = batch.first_offset + batch.entries.len() as u64;
            last_offset = Some(expected - 1);
        }
        end = scanner.end();
        kept = scanner.take_kept();
        let (reads, bytes) = scanner.reads();
        metrics.disk_read(reads, bytes);
        if scanner.damaged() {
            if !barrier.may_discard(expected) {
                return Err(Error::Corrupt {
                    segment: base,
                    position: end.0,
                });
            }
            // The damaged write could read as entries again once the same
            // bytes are written there: zero it.
            let zeros = usize::try_from(extent - end.0).expect("a segment fits in memory");
            segment.truncate(end.0, zeros, last_offset).await?;
            dropped = extent - end.0;
        }
    }
    segment.restore(end.0, last_offset).await?;
    info.written = end.0;
    Ok(Recovered {
        segment,
        info,
        last_offset,
        dropped,
        kept,
        resume: Resume {
            format: Format::V2,
            record: RecordWriter::resume(log_number(base), end.0, end.1),
            chain: 0,
            positions: Vec::new(),
        },
    })
}

#[cfg(test)]
#[path = "../tests/log/recover.rs"]
mod tests;
