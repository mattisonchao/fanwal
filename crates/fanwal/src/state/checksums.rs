use std::cell::RefCell;

/// The CRCs of a V1 batch's records, filled in by the writer as it writes
/// them, which the batch's appends resolve with.
#[derive(Debug)]
pub(crate) struct Checksums {
    first_offset: u64,
    crcs: RefCell<Vec<u32>>,
}

impl Checksums {
    /// For a batch whose first entry is at `first_offset`.
    pub(crate) fn new(first_offset: u64) -> Checksums {
        Checksums {
            first_offset,
            crcs: RefCell::new(Vec::new()),
        }
    }

    /// The CRCs of the batch's next records, written in order.
    pub(crate) fn extend(&self, crcs: &[u32]) {
        self.crcs.borrow_mut().extend_from_slice(crcs);
    }

    /// The CRC of the record of the entry at `offset`, once written.
    pub(crate) fn get(&self, offset: u64) -> Option<u32> {
        let index = usize::try_from(offset.checked_sub(self.first_offset)?).ok()?;
        self.crcs.borrow().get(index).copied()
    }
}

#[cfg(test)]
#[path = "../tests/state/checksums.rs"]
mod tests;
