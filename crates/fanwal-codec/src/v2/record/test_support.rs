//! Helpers shared by the record tests.

use crate::v2::record::{End, RecordAssembler, RecordWriter, Step, chain_seed, next_fragment};

/// Reads every record from `bytes`, a segment from position 0, until the data
/// ends. Returns the records and how the data ended.
pub(crate) fn read_all(bytes: &[u8], log: u32) -> (Vec<Vec<u8>>, End) {
    let mut records = Vec::new();
    let mut assembler = RecordAssembler::new();
    let mut position = 0u64;
    let mut crc = chain_seed(log);
    loop {
        let at = usize::try_from(position).unwrap().min(bytes.len());
        match next_fragment(&bytes[at..], position, crc, log) {
            Step::Padding(skip) => position += skip as u64,
            Step::Fragment(fragment) => {
                position += fragment.size as u64;
                crc = fragment.crc;
                if assembler.push(fragment.kind, fragment.payload).unwrap() {
                    records.push(assembler.take());
                }
            }
            Step::End(end) => return (records, end),
        }
    }
}

/// `len` bytes that differ with `seed`.
pub(crate) fn payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i % 251).unwrap() ^ seed)
        .collect()
}

/// `records` framed as a new segment with `log` holds them.
pub(crate) fn frame(log: u32, records: &[&[u8]]) -> Vec<u8> {
    let mut writer = RecordWriter::new(log);
    let mut out = Vec::new();
    for record in records {
        writer.write(record, &mut out);
    }
    out
}
