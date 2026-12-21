use std::time::Duration;

use super::*;
use crate::chunk::ChunkKey;

#[test]
fn a_new_slot_is_empty_and_active() {
    let now = Instant::now();
    let slot = CursorSlot::<u32>::new(now);
    assert!(slot.chunk().is_none());
    assert!(slot.pending().is_none());
    assert_eq!(slot.last_active(), now);
    assert!(!slot.take_released(), "nothing was released yet");
}

#[test]
fn touch_moves_the_last_activity() {
    let start = Instant::now();
    let slot = CursorSlot::<u32>::new(start);
    let later = start + Duration::from_secs(5);
    slot.touch(later);
    assert_eq!(slot.last_active(), later);
}

#[test]
fn the_slot_holds_a_ref_on_its_chunk() {
    let slot = CursorSlot::<u32>::new(Instant::now());
    let chunk = Rc::new(Chunk::with_capacity(ChunkKey::new(1, 2), 8));
    slot.set_chunk(Some(chunk.clone()));
    assert_eq!(Rc::strong_count(&chunk), 2, "the slot's ref and ours");
    assert!(slot.chunk().is_some_and(|held| Rc::ptr_eq(&held, &chunk)));
    slot.set_chunk(None);
    assert_eq!(
        Rc::strong_count(&chunk),
        1,
        "replacing the chunk drops the ref"
    );
}

#[test]
fn release_drops_the_refs_and_flags_it_once() {
    let slot = CursorSlot::<Rc<Chunk>>::new(Instant::now());
    let chunk = Rc::new(Chunk::with_capacity(ChunkKey::new(1, 2), 8));
    slot.set_chunk(Some(chunk.clone()));
    slot.set_pending(Some(chunk.clone()));
    assert_eq!(Rc::strong_count(&chunk), 3);
    slot.release();
    assert_eq!(Rc::strong_count(&chunk), 1, "both refs are gone");
    assert!(slot.chunk().is_none());
    assert!(slot.pending().is_none());
    assert!(slot.take_released(), "the cursor learns of the release");
    assert!(!slot.take_released(), "once");
}

#[test]
fn set_pending_replaces_the_decoded_record() {
    let slot = CursorSlot::<u32>::new(Instant::now());
    slot.set_pending(Some(1));
    slot.set_pending(Some(2));
    assert_eq!(*slot.pending(), Some(2));
    slot.set_pending(None);
    assert!(slot.pending().is_none());
}

#[test]
fn a_cursor_marked_active_counts_as_active_at_the_next_check() {
    let start = Instant::now();
    let slot = CursorSlot::<u32>::new(start);
    assert_eq!(
        slot.settle(start + Duration::from_secs(1)),
        start,
        "not marked"
    );
    slot.mark_active();
    let check = start + Duration::from_secs(5);
    assert_eq!(slot.settle(check), check);
    assert_eq!(slot.last_active(), check);
    assert_eq!(
        slot.settle(check + Duration::from_secs(5)),
        check,
        "the mark counts once: idle since that check"
    );
}
