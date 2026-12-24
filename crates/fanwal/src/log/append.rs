use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::error::Error;
use crate::metrics::Started;
use crate::read::EntryMeta;
use crate::state::{Checksums, Shared, Status};

/// The future [`Log::append`](crate::Log::append) returns: the entry's
/// [`EntryMeta`], once it is durable.
///
/// The entry was copied when `append` was called, so the future borrows
/// nothing, and dropping it doesn't cancel the write.
///
/// Clones share one append: each resolves to the same result, which is
/// decided (and counted in the metrics) once, by whichever clone sees it
/// first. Dropping any of them doesn't cancel the write either.
#[derive(Clone)]
#[must_use = "the future resolves to the entry's offset once it is durable"]
pub struct Append {
    inner: Rc<Inner>,
}

struct Inner {
    /// What the append waits for; `None` when it failed before it was taken.
    waiting: Option<Waiting>,
    /// The result, once a clone has seen it.
    outcome: RefCell<Option<Result<EntryMeta, Error>>>,
}

struct Waiting {
    shared: Rc<Shared>,
    offset: u64,
    generation: u64,
    /// In V1, where the writer puts the CRC of the entry's record.
    checksums: Option<Rc<Checksums>>,
    /// When `append` was called, for `fanwal.append.duration`.
    started: Started,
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
            inner: Rc::new(Inner {
                waiting: Some(Waiting {
                    shared,
                    offset,
                    generation,
                    checksums,
                    started,
                }),
                outcome: RefCell::new(None),
            }),
        }
    }

    pub(crate) fn failed(error: Error) -> Append {
        Append {
            inner: Rc::new(Inner {
                waiting: None,
                outcome: RefCell::new(Some(Err(error))),
            }),
        }
    }
}

impl Waiting {
    /// The append's result, once there is one; else registers `cx` for the
    /// next change of the head.
    fn poll(&self, cx: &Context<'_>) -> Poll<Result<EntryMeta, Error>> {
        let state = self.shared.state.borrow();
        let offset = self.offset;
        let durable = if self.generation == state.generation {
            offset < state.head
        } else {
            usize::try_from(self.generation)
                .ok()
                .and_then(|generation| state.ended_heads.get(generation))
                .is_some_and(|head| offset < *head)
        };
        Poll::Ready(if durable {
            Ok(EntryMeta::new(
                offset,
                self.checksums.as_ref().and_then(|crcs| crcs.get(offset)),
            ))
        } else if self.generation != state.generation {
            // A truncate, or a full disk, dropped the entry before it was
            // written.
            Err(state.dropped(self.generation))
        } else {
            match state.status {
                Status::Failed => Err(state.failed()),
                Status::Closed => Err(Error::Closed),
                Status::Open => {
                    self.shared.head.register(cx.waker());
                    return Poll::Pending;
                }
            }
        })
    }
}

impl Future for Append {
    type Output = Result<EntryMeta, Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = &*self.inner;
        if let Some(outcome) = &*inner.outcome.borrow() {
            return Poll::Ready(duplicate(outcome));
        }
        let waiting = inner
            .waiting
            .as_ref()
            .expect("an append without a result is waiting");
        let Poll::Ready(result) = waiting.poll(cx) else {
            return Poll::Pending;
        };
        let metrics = &waiting.shared.metrics;
        match &result {
            Ok(_) => metrics.append_duration.finish(waiting.started),
            Err(error) => metrics.append_failed(error),
        }
        let copy = duplicate(&result);
        *inner.outcome.borrow_mut() = Some(result);
        Poll::Ready(copy)
    }
}

fn duplicate(result: &Result<EntryMeta, Error>) -> Result<EntryMeta, Error> {
    match result {
        Ok(meta) => Ok(*meta),
        Err(error) => Err(error.duplicate()),
    }
}

#[cfg(test)]
#[path = "../tests/log/append.rs"]
mod tests;
