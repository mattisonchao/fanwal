//! Records: 32 KiB blocks, fragment headers and the chained CRC, with the
//! writer that frames a record, the reader that steps through fragments,
//! and the assembler that joins them back.

mod assembler;
mod block;
mod reader;
mod writer;

#[cfg(test)]
#[path = "../../tests/v2/record/support.rs"]
mod test_support;

pub use assembler::RecordAssembler;
pub use block::{
    BLOCK_SIZE, FragmentKind, HEADER_SIZE, block_remaining, chain_seed, fragment_crc, log_number,
    mask, unmask,
};
pub use reader::{End, Fragment, Step, next_fragment, next_fragment_unchecked};
pub use writer::RecordWriter;
