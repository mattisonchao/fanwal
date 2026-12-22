use super::*;

#[test]
fn each_offset_gets_its_records_crc_once_written() {
    let checksums = Checksums::new(10);
    assert_eq!(checksums.get(10), None, "nothing written yet");
    checksums.extend(&[7, 8]);
    checksums.extend(&[9]);
    assert_eq!(
        [10, 11, 12].map(|offset| checksums.get(offset)),
        [Some(7), Some(8), Some(9)],
        "in the order written, across writes"
    );
    assert_eq!(checksums.get(9), None, "before the batch");
    assert_eq!(checksums.get(13), None, "not written");
}
