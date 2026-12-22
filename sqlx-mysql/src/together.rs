//! granite patch: statements asked for at the same time go to the server in
//! one write.
//!
//! A request that reads five things with `join!` takes five connections, or
//! waits five round trips for one, though none of the reads needs another's
//! answer. MySQL reads commands from its socket one after another, so they
//! can all be sent at once: inside [`together`], what the pool is asked for
//! while the work runs is kept until the work can go no further without an
//! answer, then goes out on one connection in one write, and the answers are
//! read in turn. Nothing else changes: each statement still runs by itself,
//! in the order asked, and fails by itself.

use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

use futures_core::future::BoxFuture;
use sqlx_core::sql_str::SqlStr;

use crate::error::Error;
use crate::{MySqlArguments, MySqlPool, MySqlQueryResult, MySqlRow};

pub(crate) type Outcome = Result<(Vec<MySqlRow>, MySqlQueryResult), Error>;

/// A statement waiting to be sent, and where its outcome goes.
pub(crate) struct Job {
    pub(crate) sql: SqlStr,
    pub(crate) arguments: Option<MySqlArguments>,
    pub(crate) persistent: bool,
    /// The most rows kept ([`crate::MySqlConnection`]'s `run_all`).
    pub(crate) keep: usize,
    answer: Arc<Mutex<Slot>>,
}

#[derive(Default)]
struct Slot {
    outcome: Option<Outcome>,
    waker: Option<Waker>,
}

impl Job {
    pub(crate) fn finish(&self, outcome: Outcome) {
        let waker = {
            let mut slot = lock(&self.answer);
            slot.outcome = Some(outcome);
            slot.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// The outcome of a [`Job`], once it ran.
pub(crate) struct Answer(Arc<Mutex<Slot>>);

impl Future for Answer {
    type Output = Outcome;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome> {
        let mut slot = lock(&self.0);
        if let Some(outcome) = slot.outcome.take() {
            return Poll::Ready(outcome);
        }
        slot.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The statements a [`Together`] has not sent yet.
pub(crate) struct Queue {
    pool: MySqlPool,
    jobs: Mutex<Vec<Job>>,
}

thread_local! {
    /// The queue of the [`Together`] being polled on this thread.
    static CURRENT: RefCell<Option<Arc<Queue>>> = const { RefCell::new(None) };
}

/// Puts back the queue that was current before.
struct Restore(Option<Arc<Queue>>);

impl Drop for Restore {
    fn drop(&mut self) {
        CURRENT.set(self.0.take());
    }
}

impl Queue {
    /// The queue of the [`together`] this runs in, if any and if it is one
    /// of `pool`.
    pub(crate) fn current(pool: &MySqlPool) -> Option<Arc<Self>> {
        CURRENT.with_borrow(|current| {
            current
                .as_ref()
                .filter(|queue| queue.pool.same_as(pool))
                .cloned()
        })
    }

    /// Keeps a statement until the work waits; its outcome once it ran.
    pub(crate) fn push(
        &self,
        sql: SqlStr,
        arguments: Option<MySqlArguments>,
        persistent: bool,
        keep: usize,
    ) -> Answer {
        let answer = Arc::new(Mutex::new(Slot::default()));
        lock(&self.jobs).push(Job {
            sql,
            arguments,
            persistent,
            keep,
            answer: Arc::clone(&answer),
        });
        Answer(answer)
    }
}

/// Runs `work`, whose statements on `pool` go out together: those asked for
/// at the same time (`join!`) in one write, on one connection. Only what
/// `work` itself runs, not the tasks it spawns, and not what it runs on a
/// connection it acquired or in a transaction.
pub fn together<F: Future>(pool: &MySqlPool, work: F) -> Together<F> {
    Together {
        work: Box::pin(work),
        queue: Arc::new(Queue {
            pool: pool.clone(),
            jobs: Mutex::new(Vec::new()),
        }),
        sending: None,
    }
}

/// [`together`]'s future.
#[must_use = "futures do nothing unless polled"]
pub struct Together<F> {
    work: Pin<Box<F>>,
    queue: Arc<Queue>,
    sending: Option<BoxFuture<'static, ()>>,
}

impl<F: Future> Future for Together<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = &mut *self;
        let mut just_asked = false;
        loop {
            // The answers first: what woke this is most often the last of
            // them, and the work has nothing to do before.
            if let Some(sending) = &mut this.sending {
                if sending.as_mut().poll(cx).is_ready() {
                    this.sending = None;
                } else if just_asked {
                    return Poll::Pending;
                }
            }
            {
                let _restore = Restore(CURRENT.replace(Some(Arc::clone(&this.queue))));
                if let Poll::Ready(output) = this.work.as_mut().poll(cx) {
                    return Poll::Ready(output);
                }
            }
            if this.sending.is_some() {
                return Poll::Pending;
            }
            let jobs = std::mem::take(&mut *lock(&this.queue.jobs));
            if jobs.is_empty() {
                return Poll::Pending;
            }
            this.sending = Some(Box::pin(send(this.queue.pool.clone(), jobs)));
            just_asked = true;
        }
    }
}

/// Runs `jobs` on a connection of `pool`.
async fn send(pool: MySqlPool, jobs: Vec<Job>) {
    match pool.acquire().await {
        Ok(mut connection) => connection.run_together(jobs).await,
        Err(error) => fail(jobs, error),
    }
}

/// Gives `error` to every one of `jobs`.
pub(crate) fn fail(jobs: impl IntoIterator<Item = Job>, error: Error) {
    let mut jobs = jobs.into_iter();
    let first = jobs.next();
    for job in jobs {
        job.finish(Err(same(&error)));
    }
    if let Some(first) = first {
        first.finish(Err(error));
    }
}

/// Another error that says the same (an [`Error`] cannot be cloned).
fn same(error: &Error) -> Error {
    match error {
        Error::PoolTimedOut => Error::PoolTimedOut,
        Error::PoolClosed => Error::PoolClosed,
        Error::WorkerCrashed => Error::WorkerCrashed,
        Error::Io(io) => Error::Io(io::Error::new(io.kind(), io.to_string())),
        other => Error::Protocol(other.to_string()),
    }
}
