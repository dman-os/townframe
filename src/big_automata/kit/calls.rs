//! The skeleton every driver in `big_automata` and `big_hive` shares: how a sans-IO machine is
//! run against real I/O. The machines stay different (their commands, their inputs, what a
//! call is), and this module holds only what is identical in each loop.
//!
//! # The skeleton
//!
//! 1. **One loop owns the machine.** Every input reaches it from one future, one at a time, and
//!    the machine is never borrowed across an await. The loop is an `async fn` the `start`
//!    function of the driver returns beside its handle.
//! 2. **The driver spawns nothing.** The embedder spawns the loop future (`tokio::spawn`
//!    natively, `spawn_local` in the browser). Calls are futures polled inside the loop, in a
//!    [`Pool`], not tasks.
//! 3. **Inferred future types, never `dyn`-boxed.** A pool is generic over one concrete future
//!    type, which is the opaque type a function returns (`impl Future`). When a driver issues
//!    more than one kind of call, the kinds are one `async fn`, or an
//!    [`Either`](futures::future::Either) of async blocks, never a `Box<dyn Future>`.
//! 4. **No `Send` bounds on type parameters.** Whether the loop future is `Send` is auto-trait
//!    leakage from the embedder's concrete types, so a browser backend holding JS handles
//!    works and a native one spawns on tokio.
//! 5. **Every command is executed once and every call's outcome is reported once.** A `Cancel`
//!    drops the call's future and still reports `Cancelled` ([`Aborts::track`]), so the machine
//!    frees the slot. The one exception is a connection lost wholesale: the loop clears the
//!    pool and the machine that would hear the reports is gone.
//! 6. **The loop waits for the next input, the next call outcome or the machine's `next_due`,
//!    whichever is first** ([`Pool::wait`]), and flushes the machine after every batch of
//!    inputs, so the commands it owes are issued before the loop waits again.
//! 7. **The clock is injected** (`Clock`, built on `web_time`) and sleeps go through
//!    `n0_future::time`, never `tokio::time`, so the loop builds for
//!    `wasm32-unknown-unknown`.
//! 8. **Errors.** A transport or backend error is an outcome the machine retries; a store
//!    error or a broken invariant panics the loop, which the embedder's spawn surfaces.
//!
//! # Where the drivers differ
//!
//! - Extra input arms: the outbox driver also polls a [`RevStream`](crate::rev::RevStream) of
//!   its table; the peer driver also polls the closes of replaced sessions. Both are the
//!   `extra` arm of [`Pool::wait`].
//! - Work between flushes: the peer driver persists cursors through a write that must keep
//!   polling the pool meanwhile ([`Pool::next`]), and then flushes again.
//!
//! # The loop awaits only with its calls polled
//!
//! 9. **A loop never awaits something that can wait on one of its own calls without polling its
//!    pool meanwhile** ([`Pool::drive`]). A call is a future only the loop polls, so while the
//!    loop awaits a read inline, a call of the pool that already queued behind the same limited
//!    resource (a database's two read connections are granted first come, first served) is not
//!    polled, never takes its turn, and the loop's own wait queues behind it for good. The
//!    inline await is therefore driven beside the pool, and the outcomes that come meanwhile are
//!    handed back to be fed after the machine's next flush (the machine may owe a cancel of a call
//!    that has since ended, which must land before the call's abort handle is forgotten).
//!    [`turn::OneTurn`] is the fixture every driver's tests run the law with: a pooled call holds
//!    the turn while an inline await of the loop needs it. Audited at the time of writing: the
//!    Hub's flush, ready-settling and input handling, the peer driver's route updates and the
//!    keyhive driver's evictions awaited inline and were fixed; the outbox's cursor write
//!    already polled its calls, and the Document and Write coordinator loops await nothing inline.
//! - Call lifetime: a peer driver's calls die with their connection (the pool is cleared);
//!   an outbox driver's landings are never cancelled and are not tracked in [`Aborts`].
//! - Not loop-shaped: the long-poll driver has no loop. A parked poll is a future its caller
//!   awaits and that ticks a shared machine behind a lock when its own timer fires, so it
//!   shares laws 2, 4 and 7 with the others but nothing of this module.
//!
//! The four machines of `big_hive` are driven with these pieces and follow the same laws.

use std::collections::BTreeMap;

use futures::FutureExt;
use futures::StreamExt;
use futures::future::AbortHandle;
use futures::future::Abortable;
use futures::stream::FuturesUnordered;

use super::Instant;

/// What [`Pool::wait`] woke for.
#[derive(Debug)]
pub enum Event<I, O, X> {
    /// A call finished.
    Done(O),
    /// An input arrived, or `None` when every sender is gone: the loop's cue to end.
    Input(Option<I>),
    /// The driver's own arm finished.
    Extra(X),
    /// The machine's `next_due` has passed.
    Timer,
}

/// The calls in flight: futures of one concrete type, polled by the loop that owns them.
pub struct Pool<F>(FuturesUnordered<F>);

impl<F> Default for Pool<F> {
    fn default() -> Self {
        Self(FuturesUnordered::new())
    }
}

impl<F: Future> Pool<F> {
    pub fn extend(&mut self, calls: impl IntoIterator<Item = F>) {
        self.0.extend(calls);
    }

    /// Drop every call without a report.
    pub fn clear(&mut self) {
        self.0.clear();
    }

    /// The next call outcome, pending while there are no calls. Cancel-safe.
    pub async fn next(&mut self) -> F::Output {
        if self.0.is_empty() {
            std::future::pending().await
        } else {
            self.0.next().await.expect("a non-empty set yields")
        }
    }

    /// Await `work`, polling the calls meanwhile, so that a call of this pool that `work` waits
    /// behind (a queued turn for a connection, say) takes its turn. The outcomes of the calls
    /// that end meanwhile come back with the result, for the loop to feed after its next flush.
    pub async fn drive<T>(&mut self, work: impl Future<Output = T>) -> (T, Vec<F::Output>) {
        let mut finished = Vec::new();
        let work = work.fuse();
        futures::pin_mut!(work);
        let out = loop {
            let call = self.next().fuse();
            futures::pin_mut!(call);
            futures::select_biased! {
                out = work => break out,
                done = call => finished.push(done),
            }
        };
        (out, finished)
    }

    /// Wait for the first of a call outcome, an input, `extra` and the machine's `next_due`,
    /// in that order of priority when several are ready. `extra` is the driver's own arm
    /// (pass `std::future::pending()` for none). A `due` of `None` never fires.
    pub async fn wait<I, X>(
        &mut self,
        inputs: &async_channel::Receiver<I>,
        extra: impl Future<Output = X>,
        now: Instant,
        due: Option<Instant>,
    ) -> Event<I, F::Output, X> {
        let call = self.next().fuse();
        let input = inputs.recv().fuse();
        let extra = extra.fuse();
        let timer = async {
            match due {
                Some(at) => n0_future::time::sleep(at.saturating_duration_since(now)).await,
                None => std::future::pending().await,
            }
        }
        .fuse();
        futures::pin_mut!(call, input, extra, timer);
        futures::select_biased! {
            done = call => Event::Done(done),
            input = input => Event::Input(input.ok()),
            extra = extra => Event::Extra(extra),
            () = timer => Event::Timer,
        }
    }
}

/// The abort handles of the cancellable calls of one machine, keyed by the machine's call id.
pub struct Aborts<Id>(BTreeMap<Id, AbortHandle>);

impl<Id> Default for Aborts<Id> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<Id: Ord> Aborts<Id> {
    /// Make `call` cancellable by `id`. The returned future resolves to `call`'s output, or to
    /// `cancelled` if [`cancel`](Self::cancel) is called first, in which case `call` is dropped
    /// unfinished. Either way it resolves once, and the loop reports it and then
    /// [`finish`](Self::finish)es the id.
    pub fn track<F: Future>(
        &mut self,
        id: Id,
        call: F,
        cancelled: F::Output,
    ) -> impl Future<Output = F::Output> + use<Id, F> {
        let (handle, registration) = AbortHandle::new_pair();
        assert!(
            self.0.insert(id, handle).is_none(),
            "a call id is issued once"
        );
        async move {
            Abortable::new(call, registration)
                .await
                .unwrap_or(cancelled)
        }
    }

    /// Cancel a call in flight: its future stops at its next poll and reports `cancelled`.
    pub fn cancel(&self, id: &Id) {
        self.0[id].abort();
    }

    /// The call's outcome was reported: forget its handle.
    pub fn finish(&mut self, id: &Id) {
        self.0
            .remove(id)
            .expect("a call's outcome is reported once");
    }

    /// How many tracked calls have not been finished.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// The fixture of law 9, for every driver's tests: a resource with one turn at a time that a
/// call **holds across polls**, as a database's single writer is held by a call between two of
/// its statements, and its two read connections by two calls. A driver test makes one pooled call
/// [`hold`](turn::OneTurn::hold) the turn and one inline await of the loop
/// [`take`](turn::OneTurn::take) it: a loop that awaits the second without polling its pool hangs
/// (the law's test fails by timeout), one that drives its pool finishes.
#[cfg(any(test, feature = "test-support"))]
pub mod turn {
    use std::sync::Arc;

    use tokio::sync::Semaphore;

    /// One turn, granted first come, first served. Clones share it.
    #[derive(Clone)]
    pub struct OneTurn(Arc<Semaphore>);

    impl Default for OneTurn {
        fn default() -> Self {
            Self(Arc::new(Semaphore::new(1)))
        }
    }

    /// Pending once, woken at once: one more poll of whoever awaits it, which a loop that is
    /// not polling its pool never gives.
    async fn poll_again() {
        let mut yielded = false;
        std::future::poll_fn(|context| {
            if yielded {
                std::task::Poll::Ready(())
            } else {
                yielded = true;
                context.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        })
        .await;
    }

    impl OneTurn {
        /// Take the turn, hold it across `polls` more polls of the caller, then run `work`
        /// with it still held.
        pub async fn hold<T>(&self, polls: usize, work: impl Future<Output = T>) -> T {
            let _turn = self.0.acquire().await.expect("the turn is never closed");
            for _ in 0..polls {
                poll_again().await;
            }
            work.await
        }

        /// Take the turn for `work` alone.
        pub async fn take<T>(&self, work: impl Future<Output = T>) -> T {
            self.hold(0, work).await
        }

        /// Whether someone holds the turn now.
        pub fn is_held(&self) -> bool {
            self.0.available_permits() == 0
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures::FutureExt as _;
    use tokio::sync::Semaphore;

    use super::*;

    /// The deadlock [`Pool::drive`] is for, on tokio's fair semaphore (a database's read
    /// connections are granted the same way): a call of the pool queued first for the one permit,
    /// and the loop's own inline wait queued second. When the holder lets go, the permit is the
    /// call's, and it is the call's to give back, which it only does when polled. Awaited
    /// inline, the loop's wait never ends; driven beside the pool, the call takes its turn and
    /// the wait is served. It hung the Hub, which awaited a read inside its flush with the
    /// sedimentree feed's read queued in its pool.
    #[tokio::test]
    async fn a_wait_queued_behind_a_call_of_the_pool_is_served_when_the_pool_is_driven() {
        let permits = Arc::new(Semaphore::new(1));
        let holder = Arc::clone(&permits).acquire_owned().await.unwrap();
        let mut pool: Pool<std::pin::Pin<Box<dyn Future<Output = u8>>>> = Pool::default();
        let queued = Arc::clone(&permits);
        pool.extend([Box::pin(async move {
            drop(queued.acquire().await.unwrap());
            1_u8
        }) as std::pin::Pin<Box<dyn Future<Output = u8>>>]);
        // the call polls once and queues for the permit, ahead of what follows
        assert!(pool.next().now_or_never().is_none());
        drop(holder);

        // awaited inline, the wait queues behind the call, which nobody polls
        let inline = tokio::time::timeout(Duration::from_millis(200), permits.acquire()).await;
        assert!(
            inline.is_err(),
            "the inline wait should be stuck behind the call"
        );

        let (served, ended) = tokio::time::timeout(
            Duration::from_secs(5),
            pool.drive(async { permits.acquire().await.is_ok() }),
        )
        .await
        .expect("the driven wait is served");
        assert!(served);
        assert_eq!(
            ended,
            vec![1],
            "the call ended meanwhile and is handed back"
        );
    }
}
