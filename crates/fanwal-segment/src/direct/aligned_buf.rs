//! A heap buffer aligned for direct I/O.

#![allow(unsafe_code)]

use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::mem::MaybeUninit;
use std::ptr::NonNull;

use compio::buf::{IoBuf, IoBufMut, SetLen};

/// The alignment and size unit of direct I/O.
pub const PAGE_SIZE: usize = 4096;

/// A byte buffer whose address and capacity are multiples of [`PAGE_SIZE`],
/// as direct I/O needs. Its capacity is fixed when it is made.
pub struct AlignedBuf {
    ptr: NonNull<u8>,
    len: usize,
    capacity: usize,
}

impl AlignedBuf {
    /// An empty buffer holding at least `capacity` bytes, rounded up to a
    /// whole number of pages (at least one).
    #[must_use]
    pub fn with_capacity(capacity: usize) -> AlignedBuf {
        let capacity = capacity.max(1).div_ceil(PAGE_SIZE) * PAGE_SIZE;
        let layout = Layout::from_size_align(capacity, PAGE_SIZE).expect("a valid layout");
        // SAFETY: the layout has a non-zero size.
        let ptr = unsafe { alloc_zeroed(layout) };
        let Some(ptr) = NonNull::new(ptr) else {
            handle_alloc_error(layout)
        };
        AlignedBuf {
            ptr,
            len: 0,
            capacity,
        }
    }

    /// The bytes the buffer can hold.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The bytes it holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether it holds no byte.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The bytes it holds.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: the allocation is `capacity` initialized bytes (allocated
        // zeroed, then only written with initialized bytes), `len <=
        // capacity`, and the borrow of `self` keeps it alive and unchanged.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    /// Empties the buffer, keeping its memory.
    pub fn clear(&mut self) {
        self.len = 0;
    }

    /// Appends `bytes`.
    ///
    /// # Panics
    ///
    /// If they don't fit in the capacity.
    pub fn extend_from_slice(&mut self, bytes: &[u8]) {
        assert!(
            self.len + bytes.len() <= self.capacity,
            "{} bytes don't fit after {} in an aligned buffer of {}",
            bytes.len(),
            self.len,
            self.capacity
        );
        // SAFETY: the destination range is inside the allocation (checked
        // above) and can't overlap `bytes`, which `&mut self` excludes.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                self.ptr.as_ptr().add(self.len),
                bytes.len(),
            );
        }
        self.len += bytes.len();
    }

    /// Grows the buffer to `len` bytes with zeros, or shortens it.
    ///
    /// # Panics
    ///
    /// If `len` is larger than the capacity.
    pub fn resize(&mut self, len: usize) {
        assert!(
            len <= self.capacity,
            "resize to {len} in an aligned buffer of {}",
            self.capacity
        );
        if len > self.len {
            // SAFETY: `[self.len, len)` is inside the allocation.
            unsafe {
                std::ptr::write_bytes(self.ptr.as_ptr().add(self.len), 0, len - self.len);
            }
        }
        self.len = len;
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        let layout = Layout::from_size_align(self.capacity, PAGE_SIZE).expect("a valid layout");
        // SAFETY: `ptr` was allocated in `with_capacity` with this layout.
        unsafe { dealloc(self.ptr.as_ptr(), layout) }
    }
}

impl std::fmt::Debug for AlignedBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlignedBuf")
            .field("len", &self.len)
            .field("capacity", &self.capacity)
            .finish()
    }
}

impl IoBuf for AlignedBuf {
    fn as_init(&self) -> &[u8] {
        self.as_slice()
    }
}

impl SetLen for AlignedBuf {
    unsafe fn set_len(&mut self, len: usize) {
        debug_assert!(len <= self.capacity, "set_len past the capacity");
        self.len = len;
    }
}

impl IoBufMut for AlignedBuf {
    fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
        // SAFETY: the allocation is `capacity` bytes, and `&mut self` makes
        // this the only borrow of it.
        unsafe {
            std::slice::from_raw_parts_mut(
                self.ptr.as_ptr().cast::<MaybeUninit<u8>>(),
                self.capacity,
            )
        }
    }
}

#[cfg(test)]
#[path = "../tests/direct/aligned_buf.rs"]
mod tests;
