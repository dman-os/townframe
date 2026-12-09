//! The execution-host seam: what the driver asks of whatever runs one attempt at a job.
//!
//! # Laws
//!
//! 1. **Spawn classifies its failures.** A permanent mismatch (unknown key, missing pinned
//!    revision) is [`SpawnError::Rejected`]; transient capacity or transport trouble is
//!    [`SpawnError::Unavailable`]. The partition pauses on the first and backs off on the second.
//! 2. **A session yields in journal order.** [`HostSession::next_yield`] reports the attempt's
//!    next boundary; a yield that [`Yield::ends_session`] is its last.
//! 3. **A resume answers the last yield.** [`HostSession::resume`] feeds the partition's answer
//!    to the yield that asked for it; the host's replay machine enforces the correlation.
//! 4. **No `Send` bounds.** Whether a session is `Send` is its wflow future's to say; the seam
//!    adds none and takes none away, so a browser host holding JS handles works unchanged.

use std::future::Future;

use big_automata::kit::Clock;
use wflow_core::activation::SpawnError;
use wflow_core::protocol::Resume;
use wflow_core::protocol::Start;
use wflow_core::protocol::Yield;
use wflow_core::session::Session;
use wflow_wdk::Json;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;

/// One attempt the driver holds and polls like any other call of its pool. Dropping it cancels
/// the attempt; a cancelled call still reports once (law 5 of [`big_automata::kit::calls`]).
pub trait HostSession {
    /// Run the attempt until it has something to tell the partition. After a yield that does not
    /// end the session, the next call must follow a [`resume`](Self::resume).
    fn next_yield(&mut self) -> impl Future<Output = Yield>;

    /// The partition's answer to the last yield.
    fn resume(&mut self, resume: Resume);
}

/// Whatever runs attempts for the driver: an in-process router natively, a Wasm component host
/// through WIT imports later. The driver never learns which.
pub trait Host {
    type Session: HostSession;

    /// Begin the attempt `start` describes. The returned session has not run yet.
    fn spawn(&self, start: Start) -> impl Future<Output = Result<Self::Session, SpawnError>>;
}

impl<H: Host + ?Sized> Host for std::sync::Arc<H> {
    type Session = H::Session;

    fn spawn(&self, start: Start) -> impl Future<Output = Result<Self::Session, SpawnError>> {
        (**self).spawn(start)
    }
}

impl<F> HostSession for Session<F>
where
    F: Future<Output = Result<Json, WflowError>>,
{
    fn next_yield(&mut self) -> impl Future<Output = Yield> {
        Session::next_yield(self)
    }

    fn resume(&mut self, resume: Resume) {
        Session::resume(self, resume);
    }
}

/// The native execution host: routes a wflow key to an in-process future through PR 1's
/// [`Session`]. A key the router does not serve is [`SpawnError::Rejected`]; the router itself
/// decides what is permanent versus transient. `F` is the router's future type, inferred from the
/// closure passed to [`new`](Self::new).
pub struct NativeHost<R, F> {
    clock: Clock,
    route: R,
    _future: std::marker::PhantomData<fn() -> F>,
}

impl<R, F> NativeHost<R, F>
where
    R: Fn(&str, WflowCtx, Json) -> Option<F>,
    F: Future<Output = Result<Json, WflowError>>,
{
    pub fn new(clock: Clock, route: R) -> Self {
        Self {
            clock,
            route,
            _future: std::marker::PhantomData,
        }
    }
}

impl<R, F> Host for NativeHost<R, F>
where
    R: Fn(&str, WflowCtx, Json) -> Option<F>,
    F: Future<Output = Result<Json, WflowError>>,
{
    type Session = Session<F>;

    fn spawn(&self, start: Start) -> impl Future<Output = Result<Self::Session, SpawnError>> {
        let key = start.wflow_key.clone();
        let spawned = Session::start(start, Clock::clone(&self.clock), &self.route);
        async move {
            spawned.ok_or_else(|| SpawnError::Rejected {
                message: format!("no handler serves wflow key {key:?}"),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::sync::Arc;

    use futures::executor::block_on;

    use super::*;
    use big_automata::kit::Clock;
    use big_automata::kit::Instant;
    use wflow_core::protocol::EntryRetryInfo;
    use wflow_wdk::WflowCtx;
    use wflow_wdk::port::StepKind;
    use wflow_wdk::port::StepMeta;
    use wflow_wdk::port::StepOutcome;

    fn clock() -> Clock {
        Arc::new(Instant::now)
    }

    fn start(key: &str) -> Start {
        Start {
            job_id: format!("{key}#1"),
            wflow_key: key.into(),
            args_json: "null".into(),
            journal: vec![],
            retry_info: EntryRetryInfo::default(),
        }
    }

    async fn echo(mut cx: WflowCtx, _args: Json) -> Result<Json, WflowError> {
        let n: u32 = cx.run("work", || async { Ok(7u32) }).await?;
        Ok(n.to_string())
    }

    #[test]
    fn native_host_routes_a_known_key_and_yields_completed_then_finished() {
        let host = NativeHost::new(clock(), |key, cx, args| {
            (key == "echo").then(|| echo(cx, args))
        });
        let mut session = block_on(host.spawn(start("echo"))).unwrap();
        let yielded = block_on(session.next_yield());
        assert_eq!(
            yielded,
            Yield::Completed {
                step: 0,
                meta: StepMeta {
                    kind: StepKind::Run,
                    name: Some("work".into()),
                },
                outcome: StepOutcome::Value("7".into()),
            }
        );
        session.resume(Resume::Committed { step: 0 });
        assert_eq!(
            block_on(session.next_yield()),
            Yield::Finished {
                steps: 1,
                result: Ok("7".into()),
            }
        );
    }

    #[test]
    fn a_key_the_router_does_not_serve_is_rejected() {
        let host = NativeHost::new(clock(), |_key, _cx, _args| {
            None::<std::future::Ready<Result<Json, WflowError>>>
        });
        let err = block_on(host.spawn(start("ghost")))
            .err()
            .expect("an unserved key is rejected");
        assert!(matches!(err, SpawnError::Rejected { .. }));
    }

    #[test]
    fn a_not_send_wflow_future_works_through_the_seam() {
        fn assert_host_session<S: HostSession>(_: &S) {}
        let host = NativeHost::new(clock(), |_key, _cx, _args| {
            Some(async {
                let rc = Rc::new(0u32);
                futures::future::pending::<()>().await;
                Ok(rc.to_string())
            })
        });
        let session = block_on(host.spawn(start("anything"))).unwrap();
        assert_host_session(&session);
    }
}
