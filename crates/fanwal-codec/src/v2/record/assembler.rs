use crate::error::CodecError;
use crate::v2::record::FragmentKind;

/// Joins the fragments of a record split across blocks.
#[derive(Debug, Default)]
pub struct RecordAssembler {
    buffer: Vec<u8>,
    partial: bool,
}

impl RecordAssembler {
    /// An assembler holding no fragment.
    #[must_use]
    pub fn new() -> RecordAssembler {
        RecordAssembler::default()
    }

    /// Whether a record has been started and not finished.
    #[must_use]
    pub fn is_partial(&self) -> bool {
        self.partial
    }

    /// Adds a fragment. Returns `true` when it completes a record, which
    /// [`take`](RecordAssembler::take) then returns.
    ///
    /// # Errors
    ///
    /// [`CodecError::OutOfOrder`] when the fragment can't follow the ones
    /// before it.
    pub fn push(&mut self, kind: FragmentKind, payload: &[u8]) -> Result<bool, CodecError> {
        match (kind, self.partial) {
            (FragmentKind::Full, false) => {
                self.buffer.clear();
                self.buffer.extend_from_slice(payload);
                Ok(true)
            }
            (FragmentKind::First, false) => {
                self.buffer.clear();
                self.buffer.extend_from_slice(payload);
                self.partial = true;
                Ok(false)
            }
            (FragmentKind::Middle, true) => {
                self.buffer.extend_from_slice(payload);
                Ok(false)
            }
            (FragmentKind::Last, true) => {
                self.buffer.extend_from_slice(payload);
                self.partial = false;
                Ok(true)
            }
            (kind, partial) => {
                self.clear();
                Err(CodecError::OutOfOrder { kind, partial })
            }
        }
    }

    /// The completed record, leaving the assembler empty.
    #[must_use]
    pub fn take(&mut self) -> Vec<u8> {
        self.partial = false;
        std::mem::take(&mut self.buffer)
    }

    /// Drops any partial record.
    pub fn clear(&mut self) {
        self.buffer.clear();
        self.partial = false;
    }
}

#[cfg(test)]
#[path = "../../tests/v2/record/assembler.rs"]
mod tests;
