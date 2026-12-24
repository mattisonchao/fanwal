use super::*;
use crate::testing::{
    WakeCount, builder, entry, fail, is_test_failure, shared, temp_dir, v1_builder,
};

/// Polls `append` once with a waker that counts its wakes.
fn poll_once(append: &mut Append, waker: &std::task::Waker) -> Poll<Result<EntryMeta, Error>> {
    Pin::new(append).poll(&mut Context::from_waker(waker))
}

#[test]
fn a_failed_append_resolves_to_its_error() {
    let (waker, wakes) = WakeCount::waker();
    let mut append = Append::failed(Error::EntryTooLarge { size: 9, max: 8 });
    assert!(
        matches!(
            poll_once(&mut append, &waker),
            Poll::Ready(Err(Error::EntryTooLarge { size: 9, max: 8 }))
        ),
        "the error it was made with"
    );
    assert_eq!(wakes.get(), 0, "ready at once");
}

#[compio::test]
async fn an_append_waits_until_the_head_passes_it() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let (waker, wakes) = WakeCount::waker();
    let mut append = Append::waiting(shared.clone(), 5, 0, None, None);
    assert!(
        poll_once(&mut append, &waker).is_pending(),
        "offset 5 isn't durable at head 0"
    );
    shared.state.borrow_mut().head = 5;
    shared.head.notify();
    assert_eq!(wakes.get(), 1, "a moving head wakes the append");
    assert!(
        poll_once(&mut append, &waker).is_pending(),
        "head 5 is not past offset 5"
    );
    shared.state.borrow_mut().head = 6;
    assert!(
        matches!(
            poll_once(&mut append, &waker),
            Poll::Ready(Ok(EntryMeta {
                offset: 5,
                checksum: None,
                ..
            }))
        ),
        "durable once the head is past it"
    );
}

#[compio::test]
async fn an_append_that_isnt_durable_fails_with_the_log() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let (waker, _) = WakeCount::waker();
    let mut failed = Append::waiting(shared.clone(), 0, 0, None, None);
    let mut durable = Append::waiting(shared.clone(), 0, 0, None, None);
    fail(&shared);
    assert!(
        matches!(
            poll_once(&mut failed, &waker),
            Poll::Ready(Err(ref error)) if is_test_failure(error)
        ),
        "a failed log fails the appends not yet durable"
    );
    shared.state.borrow_mut().head = 1;
    assert!(
        matches!(
            poll_once(&mut durable, &waker),
            Poll::Ready(Ok(EntryMeta {
                offset: 0,
                checksum: None,
                ..
            }))
        ),
        "an append made durable before the failure still succeeds"
    );
    let mut closed = Append::waiting(shared.clone(), 1, 0, None, None);
    shared.state.borrow_mut().status = Status::Closed;
    assert!(
        matches!(
            poll_once(&mut closed, &waker),
            Poll::Ready(Err(Error::Closed))
        ),
        "a closed log fails them as closed"
    );
}

#[compio::test]
async fn an_append_from_before_a_truncate_checks_the_head_its_generation_ended_at() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let (waker, _) = WakeCount::waker();
    let mut written = Append::waiting(shared.clone(), 7, 0, None, None);
    let mut dropped = Append::waiting(shared.clone(), 12, 0, None, None);
    {
        // Generation 0 ended at head 10; the log is now at head 3.
        let mut state = shared.state.borrow_mut();
        state.ended_heads.push(10);
        state.generation = 1;
        state.head = 3;
    }
    assert!(
        matches!(
            poll_once(&mut written, &waker),
            Poll::Ready(Ok(EntryMeta {
                offset: 7,
                checksum: None,
                ..
            }))
        ),
        "durable before the truncate: its offset stands"
    );
    assert!(
        matches!(
            poll_once(&mut dropped, &waker),
            Poll::Ready(Err(Error::OutOfRange { head: 3 }))
        ),
        "dropped by the truncate before it was written"
    );
}

#[compio::test]
async fn a_dropped_append_is_still_written() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    drop(log.append(b"dropped"));
    let offset = log.append(b"kept").await.expect("appends").offset;
    assert_eq!(offset, 1, "the dropped append kept its offset");
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let first = cursor.next().await.expect("reads").expect("an entry");
    assert_eq!(
        &*first, b"dropped",
        "dropping the future doesn't cancel the write"
    );
}

#[compio::test]
async fn a_v1_append_resolves_to_its_records_crc() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    // Batches of several entries, across segments.
    let mut appended = Vec::new();
    for round in 0..20 {
        let pending: Vec<Append> = (round * 50..(round + 1) * 50)
            .map(|offset| log.append(&entry(offset)))
            .collect();
        for append in pending {
            appended.push(append.await.expect("appends"));
        }
    }
    assert!(
        shared(&log).state.borrow().segments.len() > 2,
        "the appends cross segments"
    );
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for (offset, got) in (0..).zip(&appended) {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(got.offset, offset, "offsets in order");
        assert!(got.checksum.is_some(), "V1 has a CRC per entry");
        assert_eq!(
            *got,
            read.meta(),
            "entry {offset}: the CRC the record stores"
        );
    }
}

#[compio::test]
async fn a_v2_append_has_no_crc() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let appended = log.append(b"entry").await.expect("appends");
    assert_eq!(
        appended,
        EntryMeta::new(0, None),
        "V2's CRC covers fragments, not entries"
    );
}

#[compio::test]
async fn clones_resolve_to_one_result() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let (waker, wakes) = WakeCount::waker();
    let mut first = Append::waiting(shared.clone(), 2, 0, None, None);
    let mut second = first.clone();
    assert!(
        poll_once(&mut first, &waker).is_pending(),
        "not durable yet"
    );
    assert!(
        poll_once(&mut second, &waker).is_pending(),
        "nor for a clone"
    );
    shared.state.borrow_mut().head = 3;
    shared.head.notify();
    assert_eq!(wakes.get(), 1, "one waker for both: woken once");
    assert!(
        matches!(poll_once(&mut second, &waker), Poll::Ready(Ok(meta)) if meta.offset == 2),
        "the clone sees it durable"
    );
    // The log fails after: the result is already decided.
    fail(&shared);
    let third = first.clone();
    assert!(
        matches!(poll_once(&mut first, &waker), Poll::Ready(Ok(meta)) if meta.offset == 2),
        "the original resolves the same"
    );
    assert!(
        matches!(third.await, Ok(meta) if meta.offset == 2),
        "so does a clone made after"
    );
}

#[compio::test]
async fn clones_of_a_failed_append_share_its_error() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let (waker, _) = WakeCount::waker();
    let mut first = Append::waiting(shared.clone(), 0, 0, None, None);
    let mut second = first.clone();
    fail(&shared);
    assert!(
        matches!(
            poll_once(&mut first, &waker),
            Poll::Ready(Err(ref error)) if is_test_failure(error)
        ),
        "the log failed first"
    );
    shared.state.borrow_mut().status = Status::Closed;
    assert!(
        matches!(
            poll_once(&mut second, &waker),
            Poll::Ready(Err(ref error)) if is_test_failure(error)
        ),
        "a clone keeps the first result, not the later close"
    );
    let mut refused = Append::failed(Error::Closed);
    let mut copy = refused.clone();
    assert!(
        matches!(
            poll_once(&mut refused, &waker),
            Poll::Ready(Err(Error::Closed))
        ),
        "refused at once"
    );
    assert!(
        matches!(
            poll_once(&mut copy, &waker),
            Poll::Ready(Err(Error::Closed))
        ),
        "and its clone"
    );
    assert!(
        matches!(
            poll_once(&mut copy, &waker),
            Poll::Ready(Err(Error::Closed))
        ),
        "polled again, the same"
    );
}

#[compio::test]
async fn an_append_dropped_for_a_full_disk_fails_with_disk_full() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let (waker, _) = WakeCount::waker();
    let mut dropped = Append::waiting(shared.clone(), 3, 0, None, None);
    {
        // Generation 0 ended at head 3 when the next segment didn't fit.
        let mut state = shared.state.borrow_mut();
        state.ended_heads.push(3);
        state.disk_full_generations.push(0);
        state.generation = 1;
        state.head = 3;
    }
    assert!(
        matches!(
            poll_once(&mut dropped, &waker),
            Poll::Ready(Err(Error::DiskFull))
        ),
        "the disk was full: nothing of it was written"
    );
}
