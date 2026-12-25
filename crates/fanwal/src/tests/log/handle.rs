use super::*;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::task::Context;

use crate::testing::{
    WakeCount, append_all, builder, entry, fail, file_names, is_test_failure, read_all, shared,
    temp_dir, v1_builder,
};

#[compio::test]
async fn append_hands_out_offsets_in_call_order_into_one_batch() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let first = log.append(log.next_offset(), b"a");
    let second = log.append(log.next_offset(), b"bb");
    {
        let shared = shared(&log);
        let state = shared.state.borrow();
        assert_eq!(state.next_offset, 2, "two offsets handed out");
        assert_eq!(state.head, 0, "nothing durable before the writer runs");
        let batch = state.open_batch.as_ref().expect("an open batch");
        assert_eq!(
            (batch.first_offset(), batch.len()),
            (0, 2),
            "both entries wait in one batch"
        );
    }
    assert_eq!(
        second.await.expect("appends").offset,
        1,
        "the second call's offset"
    );
    assert_eq!(
        first.await.expect("appends").offset,
        0,
        "the first call's offset"
    );
}

#[compio::test]
async fn an_entry_too_large_is_refused_without_an_offset() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let max = shared(&log).max_entry;
    let refused = log.append(log.next_offset(), &vec![1; max + 1]).await;
    assert!(
        matches!(refused, Err(Error::EntryTooLarge { size, max: limit }) if size == max + 1 && limit == max),
        "the size and the limit: {refused:?}"
    );
    assert_eq!(
        log.append(log.next_offset(), &vec![1; max])
            .await
            .expect("the largest entry fits")
            .offset,
        0,
        "the refused entry took no offset"
    );
}

#[compio::test]
async fn an_empty_entry_is_refused_without_an_offset() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let refused = log.append(log.next_offset(), &[]).await;
    assert!(
        matches!(&refused, Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::InvalidInput),
        "an empty entry is invalid input: {refused:?}"
    );
    assert!(
        shared(&log).state.borrow().open_batch.is_none(),
        "the empty entry went into no batch"
    );
    assert_eq!(
        log.append(log.next_offset(), b"a")
            .await
            .expect("appends")
            .offset,
        0,
        "the refused entry took no offset"
    );
}

#[compio::test]
async fn appends_after_a_failure_or_close_are_refused() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    fail(&shared(&log));
    assert!(
        log.append(log.next_offset(), b"x")
            .await
            .is_err_and(|error| is_test_failure(&error)),
        "a failed log takes no appends"
    );
    shared(&log).state.borrow_mut().status = Status::Closed;
    assert!(
        matches!(
            log.append(log.next_offset(), b"x").await,
            Err(Error::Closed)
        ),
        "nor does a closed one"
    );
    assert_eq!(
        shared(&log).state.borrow().next_offset,
        0,
        "no offset was handed out"
    );
}

#[compio::test]
async fn a_cursor_opens_only_inside_the_log() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    shared(&log).state.borrow_mut().first_offset = 3;
    assert!(
        matches!(log.cursor(2), Err(Error::Trimmed { first: 3 })),
        "below the first offset"
    );
    assert!(
        matches!(log.cursor(11), Err(Error::OutOfRange { head: 10 })),
        "past the head"
    );
    assert_eq!(
        log.cursor(10).expect("a cursor at the head waits").offset(),
        10,
        "at the head"
    );
    assert_eq!(
        log.cursor(3).expect("at the first offset").offset(),
        3,
        "first"
    );
    let shared = shared(&log);
    shared.state.borrow_mut().status = Status::Closed;
    assert!(matches!(log.cursor(5), Err(Error::Closed)), "a closed log");
}

#[compio::test]
async fn commands_after_close_are_refused() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let handle = log.clone();
    log.close().await.expect("closes");
    assert!(matches!(handle.trim(0).await, Err(Error::Closed)), "trim");
    assert!(
        matches!(handle.truncate(0).await, Err(Error::Closed)),
        "truncate"
    );
    assert!(
        matches!(handle.clone().close().await, Err(Error::Closed)),
        "a second close"
    );
    assert!(
        shared(&handle).state.borrow().commands.is_empty(),
        "nothing is queued for a writer that is gone"
    );
}

#[compio::test]
async fn debug_shows_where_the_log_is() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..4).await;
    let shown = format!("{log:?}");
    let direct = shared(&log).direct;
    assert_eq!(
        shown,
        format!(
            "Log {{ dir: {:?}, direct: {direct}, first_offset: 0, head: 4 }}",
            dir.path()
        ),
        "its directory, I/O mode and offsets"
    );
}

#[compio::test]
async fn an_append_after_a_truncate_is_called_fails_until_it_is_done() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    for to in [5, 0] {
        let mut rewind = Box::pin(log.truncate(to));
        // Queued, not run yet.
        std::future::poll_fn(|cx| {
            assert!(
                rewind.as_mut().poll(cx).is_pending(),
                "the writer hasn't run"
            );
            std::task::Poll::Ready(())
        })
        .await;
        let late = log.append(log.next_offset(), b"late").await;
        assert!(
            matches!(late, Err(Error::OutOfRange { .. })),
            "to {to}: the truncate would drop it: {late:?}"
        );
        rewind.await.expect("truncates");
        let next = log
            .append(log.next_offset(), b"next")
            .await
            .expect("appends again");
        assert_eq!(next.offset, to, "from the new head");
    }
}

#[compio::test]
async fn deleting_a_closed_log_is_refused() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let handle = log.clone();
    log.close().await.expect("closes");
    assert!(
        matches!(handle.delete().await, Err(Error::Closed)),
        "a closed log is not deleted"
    );
    assert!(dir.path().exists(), "its directory stays");
}

#[compio::test]
async fn a_truncate_never_drops_a_committed_entry() {
    let dir = temp_dir();
    let quorum = crate::CommitWatch::new(None);
    let log = builder(dir.path())
        .quorum_commit_watch(&quorum)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..10).await;
    log.truncate(8).await.expect("nothing committed: any head");
    quorum.set(5);
    for head in [0, 3, 5] {
        let truncated = log.truncate(head).await;
        assert!(
            matches!(truncated, Err(Error::BelowCommit { commit: 5 })),
            "{head} is at or below the quorum offset: {truncated:?}"
        );
    }
    assert_eq!(log.head(), 8, "nothing changed");
    log.truncate(6).await.expect("past the quorum offset");
    assert_eq!(log.head(), 6, "cut");

    // The quorum moves while the truncate waits for the writer.
    let mut truncate = pin!(log.truncate(6));
    let (waker, _) = WakeCount::waker();
    assert!(
        truncate
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending(),
        "queued"
    );
    quorum.set(6);
    assert!(
        matches!(truncate.await, Err(Error::BelowCommit { commit: 6 })),
        "the writer checks again"
    );
    let next = log
        .append(log.next_offset(), b"next")
        .await
        .expect("the log goes on");
    assert_eq!(next.offset, 6, "at the head it kept");
}

/// Appends the largest entry a 64 KiB segment of `format` holds, a smaller
/// one and the largest again, each in a segment of its own; reads them back
/// before and after reopening.
async fn entries_of_about_a_segment(format: Format) {
    let dir = temp_dir();
    let open = || {
        Log::builder(dir.path())
            .format(format)
            .io_mode(crate::testing::io_mode())
            .segment_size(2 * fanwal_codec::BLOCK_SIZE as u64)
            .open()
    };
    let log = open().await.expect("opens");
    let max = shared(&log).max_entry;
    if format == Format::V1 {
        assert_eq!(max, (64 << 10) - 12, "the segment less a V1 header");
    } else {
        assert!(max > 63 << 10, "about the segment: {max}");
    }
    let refused = log.append(log.next_offset(), &vec![9; max + 1]).await;
    assert!(
        matches!(refused, Err(Error::EntryTooLarge { size, max: limit }) if size == max + 1 && limit == max),
        "{format:?}: one byte more: {refused:?}"
    );
    let entries: Vec<Vec<u8>> = vec![
        (0..max).map(|at| (at % 251) as u8).collect(),
        vec![1; 1000],
        (0..max).map(|at| (at % 241) as u8).collect(),
        vec![2; max - 1],
    ];
    for (offset, entry) in entries.iter().enumerate() {
        let meta = log
            .append(log.next_offset(), entry)
            .await
            .expect("an entry of about a segment");
        assert_eq!(meta.offset, offset as u64);
    }
    read_back(&log, &entries).await;
    log.close().await.expect("closes");
    let log = open().await.expect("reopens");
    assert_eq!(log.head(), 4, "{format:?}");
    read_back(&log, &entries).await;
    log.close().await.expect("closes");
}

async fn read_back(log: &Log, entries: &[Vec<u8>]) {
    let mut cursor = log.cursor(0).expect("a cursor");
    for (offset, entry) in entries.iter().enumerate() {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset as u64);
        assert!(*read == entry[..], "entry {offset} whole");
    }
}

#[compio::test]
async fn a_v1_entry_may_take_a_whole_segment() {
    entries_of_about_a_segment(Format::V1).await;
}

#[compio::test]
async fn a_v2_entry_may_take_about_a_whole_segment() {
    entries_of_about_a_segment(Format::V2).await;
}

/// Appends must carry the next offset: in order they are taken; an offset
/// too low or too high is refused at once, writes nothing, takes no offset
/// and changes nothing for the appends before and after it.
async fn appends_must_carry_the_next_offset(make: fn(&std::path::Path) -> LogBuilder) {
    let dir = temp_dir();
    let log = make(dir.path()).open().await.expect("opens");
    assert_eq!(log.next_offset(), 0, "a new log starts at 0");
    let first = log.append(0, &entry(0));
    let second = log.append(1, &entry(1));
    assert_eq!(log.next_offset(), 2, "two appends taken, not yet durable");
    for wrong in [0, 1, 3, 100, u64::MAX] {
        let mut refused = pin!(log.append(wrong, &entry(wrong % 1000)));
        let polled = refused
            .as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()));
        assert!(
            matches!(
                polled,
                std::task::Poll::Ready(Err(Error::OutOfOrder {
                    offset,
                    expected: 2
                })) if offset == wrong
            ),
            "{wrong} is refused at once: {polled:?}"
        );
        assert_eq!(log.next_offset(), 2, "a refusal takes no offset");
    }
    let third = log.append(2, &entry(2));
    for (append, offset) in [first, second, third].into_iter().zip(0..) {
        let meta = append.await.expect("an append in order succeeds");
        assert_eq!(meta.offset, offset, "the offset it carried");
    }
    assert_eq!(log.head(), 3, "nothing of the refused appends was written");
    log.close().await.expect("closes");
    let log = make(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 3, "nothing of the refused appends is on disk");
    assert_eq!(log.next_offset(), 3, "the next offset is the head");
    read_all(&log, 0, 3).await;
    log.close().await.expect("closes");
}

#[compio::test]
async fn v2_appends_must_carry_the_next_offset() {
    appends_must_carry_the_next_offset(builder).await;
}

#[compio::test]
async fn v1_appends_must_carry_the_next_offset() {
    appends_must_carry_the_next_offset(v1_builder).await;
}

/// `log.append(log.next_offset(), entry)` with no await in between is never
/// refused for its order, however appends and awaits interleave.
async fn the_next_offset_is_always_taken(make: fn(&std::path::Path) -> LogBuilder) {
    let dir = temp_dir();
    let log = make(dir.path()).open().await.expect("opens");
    let mut pending = Vec::new();
    for round in 0..40u64 {
        for _ in 0..round % 7 {
            let offset = log.next_offset();
            pending.push((offset, log.append(log.next_offset(), &entry(offset))));
        }
        if round % 3 == 0 {
            for (offset, append) in pending.drain(..) {
                let meta = append.await.expect("never refused for its order");
                assert_eq!(meta.offset, offset, "the offset it carried");
            }
            assert_eq!(log.next_offset(), log.head(), "all durable");
        }
    }
    for (offset, append) in pending {
        assert_eq!(append.await.expect("appends").offset, offset);
    }
    read_all(&log, 0, log.head()).await;
    log.close().await.expect("closes");
}

#[compio::test]
async fn v2_the_next_offset_is_always_taken() {
    the_next_offset_is_always_taken(builder).await;
}

#[compio::test]
async fn v1_the_next_offset_is_always_taken() {
    the_next_offset_is_always_taken(v1_builder).await;
}

/// After a truncate the next offset is the new head: appends that carry
/// the offsets given before it are refused, not written past the cut.
async fn a_truncate_refuses_stale_offsets(make: fn(&std::path::Path) -> LogBuilder) {
    let dir = temp_dir();
    let log = make(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    for (to, stale) in [(5, 10), (0, 5)] {
        log.truncate(to).await.expect("truncates");
        assert_eq!(log.next_offset(), to, "the next offset is the new head");
        for wrong in [stale, to + 1] {
            let refused = log.append(wrong, &entry(wrong)).await;
            assert!(
                matches!(refused, Err(Error::OutOfOrder { offset, expected })
                    if offset == wrong && expected == to),
                "{wrong} after a truncate to {to}: {refused:?}"
            );
        }
        assert_eq!(log.head(), to, "nothing written");
        append_all(&log, to..to + 5).await;
    }
    read_all(&log, 0, 5).await;
    log.close().await.expect("closes");
}

#[compio::test]
async fn v2_a_truncate_refuses_stale_offsets() {
    a_truncate_refuses_stale_offsets(builder).await;
}

#[compio::test]
async fn v1_a_truncate_refuses_stale_offsets() {
    a_truncate_refuses_stale_offsets(v1_builder).await;
}

/// The first entry `log` holds from `offset` on, read with a new cursor.
async fn first_entry(log: &Log, offset: u64) -> crate::Entry {
    log.cursor(offset)
        .expect("a cursor at the offset")
        .next()
        .await
        .expect("reads")
        .expect("the log is open")
}

/// Resets a log of `format` holding several segments to `offset`, appends
/// and reads, through a handle cloned before the reset, then reopens it.
async fn a_reset_empties_the_log_at_any_offset(make: fn(&Path) -> LogBuilder, format: Format) {
    const CRC: u32 = 0xDEAD_BEEF;
    // Below the first offset, inside the log, at its head, past it.
    for offset in [0, 2000, 3000, 9000] {
        let dir = temp_dir();
        let log = make(dir.path()).open().await.expect("opens");
        let other = log.clone();
        append_all(&log, 0..3000).await;
        log.trim(1500).await.expect("trims");
        let first = log.first_offset();
        assert!((1..2000).contains(&first), "a segment was trimmed: {first}");
        log.reset(offset, CRC).await.expect("resets");
        assert_eq!(
            (other.first_offset(), other.head()),
            (offset, offset),
            "to {offset}: an empty log there, seen by every handle"
        );
        assert_eq!(other.next_offset(), offset, "the next append goes there");
        let segments: Vec<u64> = shared(&log)
            .state
            .borrow()
            .segments
            .keys()
            .copied()
            .collect();
        assert_eq!(segments, [offset], "to {offset}: one new segment");
        assert!(
            matches!(other.cursor(offset + 1), Err(Error::OutOfRange { head }) if head == offset),
            "nothing past it"
        );
        let appended = other.append(offset, &entry(offset)).await.expect("appends");
        assert_eq!(appended.offset, offset, "the next entry gets the offset");
        let expected = (format == Format::V1).then_some(CRC);
        assert_eq!(
            appended.previous_checksum, expected,
            "chained from the seed"
        );
        append_all(&other, offset + 1..offset + 400).await;
        read_all(&log, offset, offset + 400).await;
        let read = first_entry(&log, offset).await;
        assert_eq!(read.meta(), appended, "read as appended");
        other.close().await.expect("closes");

        let log = make(dir.path()).open().await.expect("reopens");
        assert_eq!(
            (log.first_offset(), log.head()),
            (offset, offset + 400),
            "to {offset}: the new log, whole"
        );
        read_all(&log, offset, offset + 400).await;
        assert_eq!(
            first_entry(&log, offset).await.meta().previous_checksum,
            expected,
            "the chain from the seed is on disk"
        );
        log.close().await.expect("closes");
        assert!(
            file_names(dir.path())
                .iter()
                .all(|name| !name.starts_with("reset-")),
            "no temporary file is left"
        );
    }
}

#[compio::test]
async fn v2_a_reset_empties_the_log_at_any_offset() {
    a_reset_empties_the_log_at_any_offset(builder, Format::V2).await;
}

#[compio::test]
async fn v1_a_reset_empties_the_log_at_any_offset() {
    a_reset_empties_the_log_at_any_offset(v1_builder, Format::V1).await;
}

/// A reset of a log that holds no entry, at its head and elsewhere, and a
/// reset to the head of a log that holds entries.
async fn a_reset_of_an_empty_log_or_to_the_head(make: fn(&Path) -> LogBuilder, format: Format) {
    let dir = temp_dir();
    let log = make(dir.path()).open().await.expect("opens");
    for (offset, crc) in [(0, 7), (0, 8), (50, 9), (20, 10)] {
        log.reset(offset, crc).await.expect("resets");
        assert_eq!((log.first_offset(), log.head()), (offset, offset), "empty");
        assert_eq!(log.next_offset(), offset, "the next append goes there");
    }
    let appended = log.append(20, &entry(20)).await.expect("appends");
    assert_eq!(appended.offset, 20, "at the last reset's offset");
    let expected = (format == Format::V1).then_some(10);
    assert_eq!(appended.previous_checksum, expected, "the last seed counts");
    append_all(&log, 21..40).await;
    log.reset(40, 11).await.expect("resets to the head");
    assert_eq!((log.first_offset(), log.head()), (40, 40), "emptied");
    assert!(
        matches!(log.cursor(39), Err(Error::Trimmed { first: 40 })),
        "the old entries are gone"
    );
    let appended = log.append(40, &entry(40)).await.expect("appends");
    assert_eq!(appended.offset, 40, "at the head");
    let expected = (format == Format::V1).then_some(11);
    assert_eq!(
        appended.previous_checksum, expected,
        "chained from the seed"
    );
    log.close().await.expect("closes");
    let log = make(dir.path()).open().await.expect("reopens");
    assert_eq!((log.first_offset(), log.head()), (40, 41), "the new log");
    read_all(&log, 40, 41).await;
    log.close().await.expect("closes");
}

#[compio::test]
async fn v2_a_reset_of_an_empty_log_or_to_the_head() {
    a_reset_of_an_empty_log_or_to_the_head(builder, Format::V2).await;
}

#[compio::test]
async fn v1_a_reset_of_an_empty_log_or_to_the_head() {
    a_reset_of_an_empty_log_or_to_the_head(v1_builder, Format::V1).await;
}

/// A V1 log reopened empty after a reset chains from 0, unless
/// `initial_crc` seeds it again.
#[compio::test]
async fn a_v1_log_reopened_empty_after_a_reset_takes_its_initial_crc() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..30).await;
    log.reset(100, 0xABCD).await.expect("resets");
    log.close().await.expect("closes");
    let log = v1_builder(dir.path())
        .initial_crc(0xABCD)
        .open()
        .await
        .expect("reopens");
    assert_eq!((log.first_offset(), log.head()), (100, 100), "empty at 100");
    let appended = log.append(100, &entry(100)).await.expect("appends");
    assert_eq!(appended.previous_checksum, Some(0xABCD), "seeded again");
    log.close().await.expect("closes");
}

/// Appends made before a reset are written and resolve; an append made
/// while it is queued fails with `OutOfRange`. Cursors below the offset get
/// `Trimmed`, past it `OutOfRange`, and at it read the new entries; one
/// waiting at the head when the reset runs wakes.
async fn appends_and_cursors_around_a_reset(make: fn(&Path) -> LogBuilder) {
    // (reset to, a cursor's offset, what it gets: `None` reads on)
    let cases: [(u64, u64, Option<Error>); 4] = [
        (10, 5, Some(Error::Trimmed { first: 10 })),
        (10, 25, Some(Error::OutOfRange { head: 10 })),
        (31, 31, None),
        (500, 31, Some(Error::Trimmed { first: 500 })),
    ];
    for (offset, from, expected) in cases {
        let dir = temp_dir();
        let log = make(dir.path()).open().await.expect("opens");
        append_all(&log, 0..30).await;
        let before = log.append(30, &entry(30));
        let mut cursor = log.cursor(from.min(30)).expect("a cursor");
        while cursor.offset() < from {
            cursor.next().await.expect("reads").expect("open");
        }
        let mut reset = Box::pin(log.reset(offset, 1));
        let mut read = Box::pin(cursor.next());
        std::future::poll_fn(|cx| {
            assert!(reset.as_mut().poll(cx).is_pending(), "queued");
            if from == 31 {
                assert!(read.as_mut().poll(cx).is_pending(), "waits at the head");
            }
            std::task::Poll::Ready(())
        })
        .await;
        let late = log.append(log.next_offset(), b"late").await;
        assert!(
            matches!(late, Err(Error::OutOfRange { .. })),
            "to {offset}: the reset would drop it: {late:?}"
        );
        reset.await.expect("resets");
        let before = before.await.expect("written before the reset");
        assert_eq!(before.offset, 30, "the append before it");
        match expected {
            Some(expected) => {
                let got = read.await;
                assert_eq!(
                    got.as_ref().map_err(ToString::to_string).err(),
                    Some(expected.to_string()),
                    "to {offset}, a cursor at {from}: {got:?}"
                );
            }
            None => {
                let appended = log.append(offset, &entry(offset)).await.expect("appends");
                assert_eq!(appended.offset, offset, "at the offset");
                let got = read.await.expect("reads").expect("open");
                assert_eq!(got.offset(), offset, "the waiting cursor reads it");
                assert!(*got == *entry(offset), "the new entry's bytes");
            }
        }
        log.close().await.expect("closes");
    }
}

#[compio::test]
async fn v2_appends_and_cursors_around_a_reset() {
    appends_and_cursors_around_a_reset(builder).await;
}

#[compio::test]
async fn v1_appends_and_cursors_around_a_reset() {
    appends_and_cursors_around_a_reset(v1_builder).await;
}

#[compio::test]
async fn a_reset_never_drops_a_committed_entry() {
    let dir = temp_dir();
    let quorum = crate::CommitWatch::new(None);
    let log = builder(dir.path())
        .quorum_commit_watch(&quorum)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..10).await;
    quorum.set(5);
    for offset in [0, 3, 5] {
        let reset = log.reset(offset, 0).await;
        assert!(
            matches!(reset, Err(Error::BelowCommit { commit: 5 })),
            "{offset} is at or below the quorum offset: {reset:?}"
        );
    }
    assert_eq!((log.first_offset(), log.head()), (0, 10), "nothing changed");
    log.reset(6, 0).await.expect("past the quorum offset");
    assert_eq!((log.first_offset(), log.head()), (6, 6), "emptied");

    // The quorum moves while the reset waits for the writer.
    let mut reset = Box::pin(log.reset(100, 0));
    let (waker, _) = WakeCount::waker();
    assert!(
        reset
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending(),
        "queued"
    );
    quorum.set(100);
    assert!(
        matches!(reset.await, Err(Error::BelowCommit { commit: 100 })),
        "the writer checks again"
    );
    assert_eq!(log.head(), 6, "nothing changed");
    log.reset(101, 0)
        .await
        .expect("forward past the quorum offset");
    assert_eq!((log.first_offset(), log.head()), (101, 101), "emptied");
    log.close().await.expect("closes");
}

#[compio::test]
async fn a_reset_of_a_closed_or_failed_log_is_refused() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    fail(&shared(&log));
    let reset = log.reset(5, 0).await;
    assert!(
        reset.as_ref().is_err_and(is_test_failure),
        "a failed log: {reset:?}"
    );
    let handle = log.clone();
    let _ = log.close().await;
    assert!(
        matches!(handle.reset(5, 0).await, Err(Error::Closed)),
        "a closed log"
    );
}
