//! An append-only byte buffer that can be read while it grows.

#![allow(unsafe_code)]

use std::cell::Cell;
use std::mem::ManuallyDrop;
use std::ptr::NonNull;

/// A fixed-capacity buffer whose filled bytes never change: bytes are only
/// appended after them. So a slice of the filled bytes stays valid while the
/// buffer grows, which lets the writer extend the log's last chunk while
/// cursors hold entries in it.
pub(crate) struct ChunkBuf {
    ptr: NonNull<u8>,
    capacity: usize,
    len: Cell<usize>,
}

impl ChunkBuf {
    /// An empty buffer holding up to `capacity` bytes.
    pub(crate) fn with_capacity(capacity: usize) -> ChunkBuf {
        ChunkBuf::from_vec(Vec::with_capacity(capacity))
    }

    /// A buffer holding `bytes`, with their vector's capacity.
    pub(crate) fn from_vec(bytes: Vec<u8>) -> ChunkBuf {
        let mut bytes = ManuallyDrop::new(bytes);
        let ptr = NonNull::new(bytes.as_mut_ptr()).expect("a vector's pointer is never null");
        ChunkBuf {
            ptr,
            capacity: bytes.capacity(),
            len: Cell::new(bytes.len()),
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// The filled bytes.
    pub(crate) fn bytes(&self) -> &[u8] {
        // SAFETY: `[0, len)` is inside the allocation and initialized, and is
        // never written again: `append` writes only at `len` and beyond.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len.get()) }
    }

    /// Appends `bytes` after the filled ones.
    ///
    /// # Panics
    ///
    /// If they don't fit in the capacity.
    pub(crate) fn append(&self, bytes: &[u8]) {
        let len = self.len.get();
        assert!(
            len + bytes.len() <= self.capacity,
            "{} bytes don't fit after {len} in a chunk of {}",
            bytes.len(),
            self.capacity
        );
        // SAFETY: the destination `[len, len + bytes.len())` is inside the
        // allocation (checked above) and past every byte a slice can borrow,
        // so it overlaps neither `bytes` nor any slice handed out. The buffer
        // is `!Sync`, so no other thread writes or reads it.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), self.ptr.as_ptr().add(len), bytes.len());
        }
        self.len.set(len + bytes.len());
    }
}

impl Drop for ChunkBuf {
    fn drop(&mut self) {
        // SAFETY: the parts come from a vector in `from_vec`, and `len` bytes
        // are initialized.
        drop(unsafe { Vec::from_raw_parts(self.ptr.as_ptr(), self.len.get(), self.capacity) });
    }
}

#[cfg(test)]
#[path = "../tests/chunk/buf.rs"]
mod tests;
