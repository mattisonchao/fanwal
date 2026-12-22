use super::*;
use crate::testing::{append_all, builder, shared, temp_dir};

#[compio::test]
async fn append_hands_out_offsets_in_call_order_into_one_batch() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let first = log.append(b"a");
    let second = log.append(b"bb");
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
    let max = shared(&log).options.max_entry_size;
    let refused = log.append(&vec![1; max + 1]).await;
    assert!(
        matches!(refused, Err(Error::EntryTooLarge { size, max: limit }) if size == max + 1 && limit == max),
        "the size and the limit: {refused:?}"
    );
    assert_eq!(
        log.append(&vec![1; max])
            .await
            .expect("the largest entry fits")
            .offset,
        0,
        "the refused entry took no offset"
    );
}

#[compio::test]
async fn appends_after_a_failure_or_close_are_refused() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    shared(&log).state.borrow_mut().status = Status::Failed;
    assert!(
        matches!(log.append(b"x").await, Err(Error::Failed)),
        "a failed log takes no appends"
    );
    shared(&log).state.borrow_mut().status = Status::Closed;
    assert!(
        matches!(log.append(b"x").await, Err(Error::Closed)),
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
        matches!(handle.reset(0, 0).await, Err(Error::Closed)),
        "reset"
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
async fn next_offset_counts_the_appends_not_yet_durable() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    assert_eq!((log.head(), log.next_offset()), (0, 0), "an empty log");
    let pending: Vec<_> = (0..3).map(|_| log.append(b"entry")).collect();
    assert_eq!(log.head(), 0, "nothing durable yet");
    assert_eq!(log.next_offset(), 3, "three appends taken");
    let next = log.next_offset();
    let appended = log.append(b"next").await.expect("appends");
    assert_eq!(appended.offset, next, "the next append gets it");
    for append in pending {
        append.await.expect("appends");
    }
    assert_eq!((log.head(), log.next_offset()), (4, 4), "all durable");
    log.truncate(2).await.expect("truncates");
    assert_eq!(log.next_offset(), 2, "a truncate moves it back");
    log.reset(100, 0).await.expect("resets");
    assert_eq!(log.next_offset(), 100, "and a reset anywhere");
}

#[compio::test]
async fn an_append_after_a_truncate_is_called_fails_until_it_is_done() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    for reset in [false, true] {
        let to = if reset { 50 } else { 5 };
        let mut rewind: std::pin::Pin<Box<dyn Future<Output = Result<(), Error>>>> = if reset {
            Box::pin(log.reset(to, 0))
        } else {
            Box::pin(log.truncate(to))
        };
        // Queued, not run yet.
        std::future::poll_fn(|cx| {
            assert!(
                rewind.as_mut().poll(cx).is_pending(),
                "the writer hasn't run"
            );
            std::task::Poll::Ready(())
        })
        .await;
        let late = log.append(b"late").await;
        assert!(
            matches!(late, Err(Error::OutOfRange { .. })),
            "reset {reset}: the truncate would drop it: {late:?}"
        );
        rewind.await.expect("truncates");
        let next = log.append(b"next").await.expect("appends again");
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
