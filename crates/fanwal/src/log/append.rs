use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::error::Error;
use crate::metrics::Started;
use crate::state::{Checksums, Shared, Status};

/// A durable entry, as its [`Append`] resolves to it.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Appended {
    /// The entry's offset.
    pub offset: u64,
    /// In V1, the CRC its record stores: the CRC-32C of its bytes continued
    /// from the previous record's, masked, as
    /// [`Entry::checksum`](crate::Entry::checksum) reads it back. `None` in
    /// V2, whose CRC covers fragments, not entries.
    pub checksum: Option<u32>,
}

/// The future [`Log::append`](crate::Log::append) returns: the entry's
/// [`Appended`], once it is durable.
///
/// The entry was copied when `append` was called, so the future borrows
/// nothing, and dropping it doesn't cancel the write.
#[must_use = "the future resolves to the entry's offset once it is durable"]
pub struct Append {
    inner: Inner,
}

enum Inner {
    Waiting {
        shared: Rc<Shared>,
        offset: u64,
        generation: u64,
        /// In V1, where the writer puts the CRC of the entry's record.
        checksums: Option<Rc<Checksums>>,
        /// When `append` was called, for `fanwal.append.duration`.
        started: Started,
    },
    Failed(Option<Error>),
}

impl Append {
    pub(crate) fn waiting(
        shared: Rc<Shared>,
        offset: u64,
        generation: u64,
        checksums: Option<Rc<Checksums>>,
        started: Started,
    ) -> Append {
        Append {
            inner: Inner::Waiting {
                shared,
                offset,
                generation,
                checksums,
                started,
            },
        }
    }

    pub(crate) fn failed(error: Error) -> Append {
        Append {
            inner: Inner::Failed(Some(error)),
        }
    }
}

impl Future for Append {
    type Output = Result<Appended, Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (shared, offset, generation, checksums, started) = match &mut self.get_mut().inner {
            Inner::Failed(error) => {
                return Poll::Ready(Err(error
                    .take()
                    .expect("an Append polled after it completed")));
            }
            Inner::Waiting {
                shared,
                offset,
                generation,
                checksums,
                started,
            } => (shared, *offset, *generation, checksums, started),
        };
        let result = {
            let state = shared.state.borrow();
            let durable = if generation == state.generation {
                offset < state.head
            } else {
                usize::try_from(generation)
                    .ok()
                    .and_then(|generation| state.ended_heads.get(generation))
                    .is_some_and(|head| offset < *head)
            };
            if durable {
                Ok(Appended {
                    offset,
                    checksum: checksums.as_ref().and_then(|crcs| crcs.get(offset)),
                })
            } else if generation != state.generation {
                // A truncate dropped the entry before it was written.
                Err(Error::OutOfRange { head: state.head })
            } else {
                match state.status {
                    Status::Failed => Err(Error::Failed),
                    Status::Closed => Err(Error::Closed),
                    Status::Open => {
                        shared.head.register(cx.waker());
                        return Poll::Pending;
                    }
                }
            }
        };
        match &result {
            Ok(_) => shared.metrics.append_duration.finish(started.take()),
            Err(error) => shared.metrics.append_failed(error),
        }
        Poll::Ready(result)
    }
}

#[cfg(test)]
#[path = "../tests/log/append.rs"]
mod tests;
