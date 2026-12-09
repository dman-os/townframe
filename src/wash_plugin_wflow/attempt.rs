//! Per-attempt state connecting a running Wasmtime component task to a [`WasmSession`].
//!
//! Each active attempt owns one [`ReplayMachine`]. All guest WIT import calls validate step-kind
//! order against [`ReplayMachine::active_step_kind`] before mutating the machine so a malformed
//! guest faults its own attempt with [`Fault::Panicked`] rather than panicking the host process.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::RwLock;

use big_automata::kit::Clock;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use wflow_core::protocol::Fault;
use wflow_core::protocol::Resume;
use wflow_core::protocol::Yield;
use wflow_core::replay::ReplayMachine;
use wflow_driver::host::HostSession;
use wflow_wdk::Json;
use wflow_wdk::RunRetryPolicy;
use wflow_wdk::TerminalError;
use wflow_wdk::port::Entered;
use wflow_wdk::port::Settled;
use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

use crate::binds_service::townframe::wflow::types;
use crate::wit_conv;

pub(crate) type AttemptMap = Arc<RwLock<HashMap<Arc<str>, Arc<ActiveAttempt>>>>;

pub(crate) struct ActiveAttempt {
    pub(crate) job_id: String,
    clock: Clock,
    machine: Mutex<ReplayMachine>,
    yield_tx: mpsc::UnboundedSender<Yield>,
    resume_rx: Mutex<Option<mpsc::UnboundedReceiver<Resume>>>,
    cancel_token: CancellationToken,
}

impl ActiveAttempt {
    pub(crate) fn new(
        job_id: String,
        clock: Clock,
        machine: ReplayMachine,
        yield_tx: mpsc::UnboundedSender<Yield>,
        resume_rx: mpsc::UnboundedReceiver<Resume>,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            job_id,
            clock,
            machine: Mutex::new(machine),
            yield_tx,
            resume_rx: Mutex::new(Some(resume_rx)),
            cancel_token,
        }
    }

    fn verify_job_id(&self, guest_job_id: &str) -> Result<(), String> {
        if guest_job_id != self.job_id {
            return Err(format!(
                "guest passed job_id {guest_job_id:?} on attempt for {:?}",
                self.job_id
            ));
        }
        Ok(())
    }

    fn emit_yield(&self, yielded: Yield) {
        // Channel closure means the driver already dropped the WasmSession (cancelling this attempt).
        drop(self.yield_tx.send(yielded));
    }

    fn fault_protocol(&self, message: String) -> wasmtime::Error {
        let yielded = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            machine.panicked(message.clone());
            machine.take_yield()
        };
        if let Some(yielded) = yielded {
            self.emit_yield(yielded);
        }
        wasmtime::Error::msg(message)
    }

    async fn wait_for_resume(&self) -> Option<Resume> {
        struct Restore<'a> {
            slot: &'a Mutex<Option<mpsc::UnboundedReceiver<Resume>>>,
            rx: Option<mpsc::UnboundedReceiver<Resume>>,
        }
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                *self.slot.lock().expect("resume_rx mutex") = self.rx.take();
            }
        }
        let rx = self
            .resume_rx
            .lock()
            .expect("resume_rx mutex")
            .take()
            .expect("guest is single-threaded: one blocking host import at a time");
        let mut guard = Restore {
            slot: &self.resume_rx,
            rx: Some(rx),
        };
        let rx = guard.rx.as_mut().expect("just stored");
        tokio::select! {
            _ = self.cancel_token.cancelled() => None,
            cmd = rx.recv() => cmd,
        }
    }

    async fn finish_blocking_yield(&self, yielded: Yield) -> types::Settled {
        let ends = yielded.ends_session();
        self.emit_yield(yielded);
        if ends {
            // Keep the guest parked until the driver tears the session down so nothing after a
            // failing or faulting step executes in guest code.
            self.cancel_token.cancelled().await;
            return types::Settled::Ended;
        }
        let Some(resume) = self.wait_for_resume().await else {
            return types::Settled::Ended;
        };
        let now = (self.clock)();
        let settled: Option<Settled> = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            if machine.is_ended() {
                None
            } else {
                machine.resumed(now, resume);
                machine.take_settled()
            }
        };
        match settled {
            Some(settled) => wit_conv::settled_to_wit(settled),
            None => types::Settled::Ended,
        }
    }

    pub(crate) async fn handle_enter(
        &self,
        guest_job_id: &str,
        meta: StepMeta,
    ) -> wasmtime::Result<types::Entered> {
        if let Err(msg) = self.verify_job_id(guest_job_id) {
            return Err(self.fault_protocol(msg));
        }
        let (entered, yielded) = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            let entered = machine.enter(meta);
            let yielded = machine.take_yield();
            (entered, yielded)
        };
        if let Some(yielded) = yielded {
            self.emit_yield(yielded);
        }
        if matches!(entered, Entered::Ended) {
            self.cancel_token.cancelled().await;
        }
        Ok(wit_conv::entered_to_wit(entered))
    }

    pub(crate) async fn handle_ran(
        &self,
        guest_job_id: &str,
        outcome: StepOutcome,
    ) -> wasmtime::Result<types::Settled> {
        if let Err(msg) = self.verify_job_id(guest_job_id) {
            return Err(self.fault_protocol(msg));
        }
        let yielded = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            if machine.is_ended() {
                return Ok(types::Settled::Ended);
            }
            if machine.active_step_kind() != Some(StepKind::Run) {
                drop(machine);
                return Err(self.fault_protocol(
                    "protocol violation: `ran` called without an active Run step".into(),
                ));
            }
            machine.ran(outcome);
            machine
                .take_yield()
                .expect("ran always produces Yield::Completed")
        };
        Ok(self.finish_blocking_yield(yielded).await)
    }

    pub(crate) async fn handle_run_failed(
        &self,
        guest_job_id: &str,
        error: String,
        policy: Option<RunRetryPolicy>,
    ) -> wasmtime::Result<types::Settled> {
        if let Err(msg) = self.verify_job_id(guest_job_id) {
            return Err(self.fault_protocol(msg));
        }
        let now = (self.clock)();
        let yielded = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            if machine.is_ended() {
                return Ok(types::Settled::Ended);
            }
            if machine.active_step_kind() != Some(StepKind::Run) {
                drop(machine);
                return Err(self.fault_protocol(
                    "protocol violation: `run-failed` called without an active Run step".into(),
                ));
            }
            let _outcome: wflow_core::replay::RunFailed =
                machine.run_failed(now, error, policy.as_ref());
            machine
                .take_yield()
                .expect("run_failed always produces a yield")
        };
        Ok(self.finish_blocking_yield(yielded).await)
    }

    pub(crate) async fn handle_wait(
        &self,
        guest_job_id: &str,
        wait: Wait,
    ) -> wasmtime::Result<types::Settled> {
        if let Err(msg) = self.verify_job_id(guest_job_id) {
            return Err(self.fault_protocol(msg));
        }
        let expected_kind = wait.kind();
        let yielded = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            if machine.is_ended() {
                return Ok(types::Settled::Ended);
            }
            if machine.active_step_kind() != Some(expected_kind) {
                drop(machine);
                return Err(self.fault_protocol(format!(
                    "protocol violation: `wait` called without an active {expected_kind:?} step"
                )));
            }
            machine.wait(wait);
            machine
                .take_yield()
                .expect("wait always produces Yield::Wait")
        };
        Ok(self.finish_blocking_yield(yielded).await)
    }

    pub(crate) fn on_returned(&self, result: Result<Json, TerminalError>) {
        let yielded = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            machine.returned(result);
            machine.take_yield()
        };
        if let Some(yielded) = yielded {
            self.emit_yield(yielded);
        }
    }

    pub(crate) fn on_failed(&self, error: String) {
        let yielded = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            machine.failed(error);
            machine.take_yield()
        };
        if let Some(yielded) = yielded {
            self.emit_yield(yielded);
        }
    }

    pub(crate) fn on_panicked(&self, message: String) {
        let yielded = {
            let mut machine = self.machine.lock().expect("replay machine mutex");
            machine.panicked(message);
            machine.take_yield()
        };
        if let Some(yielded) = yielded {
            self.emit_yield(yielded);
        }
    }
}

/// One live Wasm attempt owned by [`wflow_driver`].
///
/// Dropping this handle cancels the guest task and removes its context from [`WflowPlugin`].
pub struct WasmSession {
    attempts: AttemptMap,
    ctx_id: Arc<str>,
    yield_rx: mpsc::UnboundedReceiver<Yield>,
    resume_tx: mpsc::UnboundedSender<Resume>,
    cancel_token: CancellationToken,
    join_handle: JoinHandle<()>,
}

impl WasmSession {
    pub(crate) fn new(
        attempts: AttemptMap,
        ctx_id: Arc<str>,
        yield_rx: mpsc::UnboundedReceiver<Yield>,
        resume_tx: mpsc::UnboundedSender<Resume>,
        cancel_token: CancellationToken,
        join_handle: JoinHandle<()>,
    ) -> Self {
        Self {
            attempts,
            ctx_id,
            yield_rx,
            resume_tx,
            cancel_token,
            join_handle,
        }
    }
}

impl HostSession for WasmSession {
    fn next_yield(&mut self) -> impl std::future::Future<Output = Yield> {
        std::future::poll_fn(|cx| {
            self.yield_rx.poll_recv(cx).map(|opt| match opt {
                Some(yielded) => yielded,
                None => Yield::Faulted(Fault::Panicked {
                    message: "wasm guest task exited without reporting a terminal yield".into(),
                }),
            })
        })
    }

    fn resume(&mut self, resume: Resume) {
        drop(self.resume_tx.send(resume));
    }
}

impl Drop for WasmSession {
    fn drop(&mut self) {
        self.cancel_token.cancel();
        self.join_handle.abort();
        self.attempts
            .write()
            .expect("active_attempts lock")
            .remove(&self.ctx_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use big_automata::kit::Instant;
    use wflow_core::protocol::EntryRetryInfo;
    use wflow_core::protocol::JournalEntry;

    fn test_clock() -> Clock {
        let base = Instant::now();
        Arc::new(move || base)
    }

    fn make_attempt(
        job_id: &str,
        journal: Vec<JournalEntry>,
    ) -> (
        Arc<ActiveAttempt>,
        mpsc::UnboundedReceiver<Yield>,
        mpsc::UnboundedSender<Resume>,
        CancellationToken,
    ) {
        let (yield_tx, yield_rx) = mpsc::unbounded_channel();
        let (resume_tx, resume_rx) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let clock = test_clock();
        let machine = ReplayMachine::new(clock(), journal, EntryRetryInfo::default());
        let attempt = Arc::new(ActiveAttempt::new(
            job_id.to_owned(),
            clock,
            machine,
            yield_tx,
            resume_rx,
            cancel.clone(),
        ));
        (attempt, yield_rx, resume_tx, cancel)
    }

    #[tokio::test]
    async fn malformed_guest_import_orders_fault_attempt_without_panicking_host() {
        // 1. `ran` without active step
        let (attempt, mut yield_rx, _resume_tx, _cancel) = make_attempt("job-1", Vec::new());
        let err = attempt
            .handle_ran("job-1", StepOutcome::Value("1".into()))
            .await
            .expect_err("ran without enter must error");
        assert!(err.to_string().contains("protocol violation"), "{err}");
        assert!(matches!(
            yield_rx.try_recv().expect("fault yield"),
            Yield::Faulted(Fault::Panicked { .. })
        ));

        // 2. `run_failed` without active step
        let (attempt, mut yield_rx, _resume_tx, _cancel) = make_attempt("job-2", Vec::new());
        let err = attempt
            .handle_run_failed("job-2", "boom".into(), None)
            .await
            .expect_err("run_failed without enter must error");
        assert!(err.to_string().contains("protocol violation"), "{err}");
        assert!(matches!(
            yield_rx.try_recv().expect("fault yield"),
            Yield::Faulted(Fault::Panicked { .. })
        ));

        // 3. `wait(Timer)` while a Run step is active
        let (attempt, mut yield_rx, _resume_tx, _cancel) = make_attempt("job-3", Vec::new());
        let entered = attempt
            .handle_enter(
                "job-3",
                StepMeta {
                    kind: StepKind::Run,
                    name: Some("s".into()),
                },
            )
            .await
            .expect("enter run");
        assert!(matches!(entered, types::Entered::Fresh));
        let err = attempt
            .handle_wait("job-3", Wait::Timer { duration_ms: 10 })
            .await
            .expect_err("wait on Run step must error");
        assert!(err.to_string().contains("protocol violation"), "{err}");
        assert!(matches!(
            yield_rx.try_recv().expect("fault yield"),
            Yield::Faulted(Fault::Panicked { .. })
        ));

        // 4. `ran` while a Sleep step is active
        let (attempt, mut yield_rx, _resume_tx, _cancel) = make_attempt("job-4", Vec::new());
        let entered = attempt
            .handle_enter(
                "job-4",
                StepMeta {
                    kind: StepKind::Sleep,
                    name: None,
                },
            )
            .await
            .expect("enter sleep");
        assert!(matches!(entered, types::Entered::Fresh));
        let err = attempt
            .handle_ran("job-4", StepOutcome::Value("null".into()))
            .await
            .expect_err("ran on Sleep step must error");
        assert!(err.to_string().contains("protocol violation"), "{err}");
        assert!(matches!(
            yield_rx.try_recv().expect("fault yield"),
            Yield::Faulted(Fault::Panicked { .. })
        ));

        // 5. Wrong job_id on enter
        let (attempt, mut yield_rx, _resume_tx, _cancel) = make_attempt("job-5", Vec::new());
        let err = attempt
            .handle_enter(
                "other-job",
                StepMeta {
                    kind: StepKind::Run,
                    name: None,
                },
            )
            .await
            .expect_err("wrong job_id must error");
        assert!(err.to_string().contains("job_id"), "{err}");
        assert!(matches!(
            yield_rx.try_recv().expect("fault yield"),
            Yield::Faulted(Fault::Panicked { .. })
        ));
    }

    #[tokio::test]
    async fn valid_step_roundtrip_and_return_yields_expected_protocol() {
        let (attempt, mut yield_rx, resume_tx, _cancel) = make_attempt("job-ok", Vec::new());
        let entered = attempt
            .handle_enter(
                "job-ok",
                StepMeta {
                    kind: StepKind::Run,
                    name: Some("compute".into()),
                },
            )
            .await
            .expect("enter");
        assert!(matches!(entered, types::Entered::Fresh));

        let attempt_clone = Arc::clone(&attempt);
        let ran_task = tokio::spawn(async move {
            attempt_clone
                .handle_ran("job-ok", StepOutcome::Value("42".into()))
                .await
        });

        let yielded = yield_rx.recv().await.expect("completed yield");
        let Yield::Completed { step, .. } = yielded else {
            panic!("expected Completed, got {yielded:?}");
        };
        assert_eq!(step, 0);
        resume_tx
            .send(Resume::Committed { step: 0 })
            .expect("send resume");

        let settled = ran_task.await.expect("join").expect("ran ok");
        assert!(matches!(settled, types::Settled::Committed));

        attempt.on_returned(Ok("42".into()));
        let final_yield = yield_rx.recv().await.expect("finished yield");
        assert!(matches!(
            final_yield,
            Yield::Finished {
                steps: 1,
                result: Ok(ref v)
            } if v == "42"
        ));
    }
}
