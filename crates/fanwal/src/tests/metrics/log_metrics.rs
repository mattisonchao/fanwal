use std::io;

use super::*;

#[test]
fn a_log_without_a_provider_records_nothing_and_reads_no_clock() {
    let metrics = LogMetrics::new(&Meter::default(), 1 << 20);
    assert!(
        metrics.append_duration.start().is_none()
            && metrics.disk_write_duration.start().is_none()
            && metrics.disk_sync_duration.start().is_none()
            && metrics.recovery_duration.start().is_none(),
        "no latency is timed"
    );
    metrics.appended(3, 300);
    metrics.append_failed(&Error::Io(io::Error::other("disk")));
    metrics.disk_read(2, 64 << 10);
    metrics.disk_written(4096);
    metrics.files(3, 1, 1 << 20);
    metrics.cursor_opened();
    metrics.cursor_read(10, 4);
    metrics.cursor_dropped();
    metrics.cache_hit();
    metrics.cache_miss();
    metrics.prefetched();
    metrics.trimmed(Trigger::Manual);
    metrics.trimmed(Trigger::Auto);
    metrics.auto_trim_failed(&Error::Io(io::Error::other("disk")));
    metrics.before_trim_failed();
    metrics.truncated();
    metrics.index_write_failed();
    metrics.write_recovered();
    metrics.closed();
    let shown = format!("{metrics:?}");
    assert!(!shown.contains("Some("), "every handle is empty: {shown}");
}
