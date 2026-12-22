use super::*;
use crate::testing::{WakeCount, builder, shared, temp_dir};

/// Polls `append` once with a waker that counts its wakes.
fn poll_once(append: &mut Append, waker: &std::task::Waker) -> Poll<Result<u64, Error>> {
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
    let mut append = Append::waiting(shared.clone(), 5, 0, None);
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
        matches!(poll_once(&mut append, &waker), Poll::Ready(Ok(5))),
        "durable once the head is past it"
    );
}

#[compio::test]
async fn an_append_that_isnt_durable_fails_with_the_log() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let shared = shared(&log);
    let (waker, _) = WakeCount::waker();
    let mut failed = Append::waiting(shared.clone(), 0, 0, None);
    let mut durable = Append::waiting(shared.clone(), 0, 0, None);
    shared.state.borrow_mut().status = Status::Failed;
    assert!(
        matches!(
            poll_once(&mut failed, &waker),
            Poll::Ready(Err(Error::Failed))
        ),
        "a failed log fails the appends not yet durable"
    );
    shared.state.borrow_mut().head = 1;
    assert!(
        matches!(poll_once(&mut durable, &waker), Poll::Ready(Ok(0))),
        "an append made durable before the failure still succeeds"
    );
    let mut closed = Append::waiting(shared.clone(), 1, 0, None);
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
    let mut written = Append::waiting(shared.clone(), 7, 0, None);
    let mut dropped = Append::waiting(shared.clone(), 12, 0, None);
    {
        // Generation 0 ended at head 10; the log is now at head 3.
        let mut state = shared.state.borrow_mut();
        state.ended_heads.push(10);
        state.generation = 1;
        state.head = 3;
    }
    assert!(
        matches!(poll_once(&mut written, &waker), Poll::Ready(Ok(7))),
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
    let offset = log.append(b"kept").await.expect("appends");
    assert_eq!(offset, 1, "the dropped append kept its offset");
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let first = cursor.next().await.expect("reads").expect("an entry");
    assert_eq!(
        &*first, b"dropped",
        "dropping the future doesn't cancel the write"
    );
}
