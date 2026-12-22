use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::error::Error;
use crate::metrics::Started;
use crate::state::{Shared, Status};

/// The future [`Log::append`](crate::Log::append) returns: the entry's
/// offset, once it is durable.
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
        started: Started,
    ) -> Append {
        Append {
            inner: Inner::Waiting {
                shared,
                offset,
                generation,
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
    type Output = Result<u64, Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (shared, offset, generation, started) = match &mut self.get_mut().inner {
            Inner::Failed(error) => {
                return Poll::Ready(Err(error
                    .take()
                    .expect("an Append polled after it completed")));
            }
            Inner::Waiting {
                shared,
                offset,
                generation,
                started,
            } => (shared, *offset, *generation, started),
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
                Ok(offset)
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
