use super::*;
use std::future::Future;
use std::pin::pin;
use std::task::Context;

use crate::testing::{WakeCount, append_all, builder, fail, is_test_failure, shared, temp_dir};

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
