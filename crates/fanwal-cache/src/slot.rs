use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Instant;

use crate::chunk::Chunk;

/// A cursor's refs, which the cache can take back from a cursor that has
/// been idle past the TTL.
///
/// The slot holds the chunk the cursor reads next, and `P`, the cursor's
/// decoded record, which may pin a chunk too. When the cache releases them,
/// the cursor finds the slot empty and reads its position again: a hard read
/// from disk if the chunk was evicted meanwhile.
#[derive(Debug)]
pub struct CursorSlot<P> {
    chunk: RefCell<Option<Rc<Chunk>>>,
    pending: RefCell<Option<P>>,
    last_active: Cell<Instant>,
    active: Cell<bool>,
    released: Cell<bool>,
}

impl<P> CursorSlot<P> {
    /// An empty slot, active at `now`.
    #[must_use]
    pub fn new(now: Instant) -> CursorSlot<P> {
        CursorSlot {
            chunk: RefCell::new(None),
            pending: RefCell::new(None),
            last_active: Cell::new(now),
            active: Cell::new(false),
            released: Cell::new(false),
        }
    }

    /// Marks the cursor active at `now`.
    pub fn touch(&self, now: Instant) {
        self.last_active.set(now);
    }

    /// Marks the cursor active without reading the clock, which costs too
    /// much to read on every entry: the next idle check takes the time it
    /// runs at instead, see [`CursorSlot::settle`].
    pub fn mark_active(&self) {
        self.active.set(true);
    }

    /// When the cursor was last active, as far as is known.
    #[must_use]
    pub fn last_active(&self) -> Instant {
        self.last_active.get()
    }

    /// When the cursor was last active, checked at `now`: a cursor marked
    /// active since the last check counts as active at `now`. So a cursor is
    /// found idle at most one check later than it would be by its clock.
    pub fn settle(&self, now: Instant) -> Instant {
        if self.active.replace(false) {
            self.last_active.set(now);
        }
        self.last_active.get()
    }

    /// The chunk the cursor holds.
    #[must_use]
    pub fn chunk(&self) -> Option<Rc<Chunk>> {
        self.chunk.borrow().clone()
    }

    /// Replaces the chunk the cursor holds.
    pub fn set_chunk(&self, chunk: Option<Rc<Chunk>>) {
        *self.chunk.borrow_mut() = chunk;
    }

    /// The cursor's decoded record.
    #[must_use]
    pub fn pending(&self) -> std::cell::Ref<'_, Option<P>> {
        self.pending.borrow()
    }

    /// Replaces the cursor's decoded record.
    pub fn set_pending(&self, pending: Option<P>) {
        *self.pending.borrow_mut() = pending;
    }

    /// Whether the cache released the refs since the last call, clearing the
    /// flag.
    pub fn take_released(&self) -> bool {
        self.released.replace(false)
    }

    /// Drops the refs. The cursor reads its position again next time.
    pub fn release(&self) {
        self.chunk.borrow_mut().take();
        self.pending.borrow_mut().take();
        self.released.set(true);
    }
}

#[cfg(test)]
#[path = "tests/slot.rs"]
mod tests;
