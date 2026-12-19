//! The keyhive rounds of the Hub: per connection `(peer, principal)`, `Idle`, `Active` and `Deferred`, from runtime2's
//! hub (`hub.rs:2808`). The round itself runs in the Keyhive boundary; this is the policy around
//! it, and the module docs of the [parent](super) state its laws (9).
//!
//! A round has *waiters*: callers who asked to hear when the peer's keyhive state has been
//! reconciled. A waiter that was queued when the round started is *admitted* to it and is
//! resolved when it finishes; one that arrived later waits for the next round, which is
//! started once, whatever the number of wants that arrived meanwhile (a notification with no
//! waiter latches the same way). A round whose completion names an admission watermark ahead of
//! the Hub's `admitted_head` is `Deferred` and finishes when the head catches up, so a waiter is
//! never told "reconciled" before the admissions it covers are projected.
//!
//! A round that fails is run again by the Hub itself, on a backoff, for as long as the peer's
//! connection stands: a notification that the failed round swallowed, or a round that no waiter
//! asked for, would otherwise leave the peer's grants unpulled until somebody synced by hand (old
//! runtime2 fixed the same hole after the fork by retrying its change subscription, `1eefadd49`).
//! The retries are the tasks of a keyed `big_automata` scheduler (`Hub::retries`), one per
//! `(peer, principal)`: a failure queues the key's task with `Config::sessions`'s `backoff` as
//! the first delay, each failure of a round the task started doubles it up to `max_backoff`, and
//! the Hub's flush, which reads the clock, ticks the scheduler and starts the round of each task
//! that fell due. A round that reconciles drops the task. A waiter, or a notification, starts a
//! round at once and leaves the pending task alone, so a round that fails again does not reset
//! the backoff; if that round reconciles, the task is gone. A task that falls due while a round is
//! in flight is delayed again.
//!
//! A round that failed for want of the peer's contact card ([`RoundFailure::NoContactCard`]) has no
//! retry task: no backoff supplies a card. Receipt wakes a waiting round, or is latched for the
//! active round in case its missing-card result is still on the way.

use std::collections::BTreeSet;
use std::fmt::Debug;

use big_automata::kit::Instant;
use big_automata::kit::scheduler::TaskId;

use super::Command;
use super::Hub;
use super::Plant;
use super::Waiter;
use crate::document::CallId;

/// Why a round did not complete, as the Keyhive boundary tells it. The old Hub kept this as the
/// text of an error (`KeyhiveSyncFailed`, `hub.rs:2738`); a caller that wants to act on it
/// (retry once the card arrives, report the peer) needs it typed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundFailure {
    /// We hold no contact card of the peer: keyhive cannot address it until the embedder gives
    /// us one ([`BigHive::receive_keyhive_contact_card`](crate::BigHive::receive_keyhive_contact_card)).
    NoContactCard,
    /// Keyhive could not be asked (its storage or driver failed).
    Unavailable,
    /// The protocol could not send the round's first frame (the connection is going away).
    NotStarted,
    /// The peer's reply, or a frame of it, failed in the handler.
    PeerFailed,
}

/// How a round's call ended, as the driver reports it to [`Hub::round_done`]: with the admission
/// sequence number it covered, or failed, or was aborted by the Hub's own
/// [`Command::CancelRound`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundResult {
    Done(u64),
    Failed(RoundFailure),
    Cancelled,
}

/// How a caller's wait for a round ended ([`Command::RoundResolved`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundEnd {
    /// A round that began after the caller asked ran to its end, and the admissions it covered
    /// are projected.
    Reconciled,
    /// The round ran and did not complete.
    Failed(RoundFailure),
    /// The peer was not connected when the caller asked.
    NotConnected,
    /// The peer's connection was lost while the caller waited.
    PeerLost,
    /// The Hub is draining.
    Draining,
}

/// The retry task of a peer's key in [`Hub::retries`], if a round failed and none reconciled since.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Retry {
    None,
    /// The task waits out its backoff.
    Waiting(TaskId),
    /// The task is due and the round in flight is the one it started (or the rerun of it).
    Running(TaskId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundState {
    Idle,
    Active {
        call: CallId,
    },
    /// The round completed, and waits for the admitted head to reach `required`.
    Deferred {
        call: CallId,
        required: u64,
    },
}

/// What names one connection of a peer to a node: unique across the hive (the node mints it).
pub type Connection = u64;

/// The connections a peer has as one of our principals: the **current** one, which is the newest,
/// and the ones it replaced, oldest first. (The Hub keys what it holds by `(peer, principal)`;
/// the connection is what a reconnect that lands before the old end is told apart by.)
#[derive(Debug)]
struct Connections {
    current: Connection,
    replaced: Vec<Connection>,
}

impl Connections {
    fn new(current: Connection) -> Self {
        Self {
            current,
            replaced: Vec::new(),
        }
    }
}

#[derive(Debug)]
pub struct PeerRound {
    connections: Connections,
    state: RoundState,
    /// The waiters the round in flight resolves.
    admitted: BTreeSet<Waiter>,
    /// Waiters that arrived during the round: the next round's.
    waiting: BTreeSet<Waiter>,
    /// A want with no waiter arrived during the round.
    notify: bool,
    /// When the round in flight was first seen by a flush (the Hub reads no clock between them).
    started: Option<Instant>,
    /// The round in flight was reported as slow ([`Command::RoundSlow`]): once per round.
    slow_reported: bool,
    /// The round in flight was told to stop because a connection of the peer ended while others
    /// stand ([`Hub::restart_round`]): the outcome that reports its stop starts a round in its
    /// place, with the demand it held.
    restart: bool,
    retry: Retry,
    /// The last round failed for want of the peer's contact card, and none has started since: it
    /// waits for [`Hub::card_received`].
    card_wanted: bool,
    /// A card committed while this round was active; its earlier lookup may still report missing.
    card_arrived: bool,
}

impl PeerRound {
    pub fn new(connection: Connection) -> Self {
        Self {
            connections: Connections::new(connection),
            state: RoundState::Idle,
            admitted: BTreeSet::new(),
            waiting: BTreeSet::new(),
            notify: false,
            started: None,
            slow_reported: false,
            restart: false,
            retry: Retry::None,
            card_wanted: false,
            card_arrived: false,
        }
    }
}

impl PeerRound {
    /// A new connection replaces the current one, which stays until it ends.
    pub(super) fn replace(&mut self, connection: Connection) {
        assert!(
            connection != self.connections.current
                && !self.connections.replaced.contains(&connection),
            "connection {connection} was reported twice"
        );
        let old = std::mem::replace(&mut self.connections.current, connection);
        self.connections.replaced.push(old);
    }

    /// The embedder's choice rather than the newest-wins default of [`replace`](Self::replace):
    /// `connection`, which stands, becomes the current one, and the one it displaces stays as a
    /// replaced one until it ends.
    pub(super) fn promote(&mut self, connection: Connection) {
        if connection == self.connections.current {
            return;
        }
        let at = self
            .connections
            .replaced
            .iter()
            .position(|held| *held == connection)
            .expect("only a connection that stands is promoted");
        self.connections.replaced.remove(at);
        let old = std::mem::replace(&mut self.connections.current, connection);
        self.connections.replaced.push(old);
    }

    /// A connection ended. `true` if it was the peer's last, so the peer is gone; otherwise
    /// `false`, with a survivor promoted if it was the current one.
    pub(super) fn end(&mut self, connection: Connection) -> bool {
        if connection != self.connections.current {
            self.connections.replaced.retain(|held| *held != connection);
            return false;
        }
        match self.connections.replaced.pop() {
            Some(survivor) => {
                self.connections.current = survivor;
                false
            }
            None => true,
        }
    }

    /// Whether `connection` stands.
    pub(super) fn holds(&self, connection: Connection) -> bool {
        self.connections.current == connection || self.connections.replaced.contains(&connection)
    }

    /// The connection the peer is current on.
    pub fn current(&self) -> Connection {
        self.connections.current
    }
}

impl<P, L> Hub<P, L>
where
    P: Ord + Clone + Debug,
    L: Ord + Clone + Debug,
{
    /// The connection the peer is current on as `principal`, if it is connected.
    pub fn connection_of(&self, peer: &P, principal: &L) -> Option<Connection> {
        self.peers
            .get(&(peer.clone(), principal.clone()))
            .map(PeerRound::current)
    }

    /// Somebody wants the peer's keyhive state reconciled: a caller that waits (`waiter`), or a
    /// notification that the peer has something. A waiter is refused at once for a peer that is
    /// not connected ([`RoundEnd::NotConnected`]), and while draining ([`RoundEnd::Draining`]).
    pub fn keyhive_wanted(&mut self, peer: &P, principal: &L, waiter: Option<Waiter>) {
        let key = (peer.clone(), principal.clone());
        if self.life != super::Life::Open {
            self.resolve(waiter.into_iter(), RoundEnd::Draining);
            return;
        }
        if !self.peers.contains_key(&key) {
            self.resolve(waiter.into_iter(), RoundEnd::NotConnected);
            return;
        }
        let round = self.peers.get_mut(&key).expect("checked above");
        match round.state {
            RoundState::Idle => {
                let admitted = waiter.into_iter().collect();
                self.start_round(&key, admitted);
            }
            RoundState::Active { .. } | RoundState::Deferred { .. } => match waiter {
                Some(waiter) => {
                    round.waiting.insert(waiter);
                }
                None => round.notify = true,
            },
        }
    }

    /// The embedder took the contact card of `peer`, as one of our principals. The card is the
    /// hive's (every individual knows the peer from it), so it starts the round of every
    /// principal the peer is connected as whose last round failed for want of it, not only of the
    /// one that took it. An active round may already have read "missing"; remember the receipt
    /// until its result is handled, without forcing a follow-up if that round reconciles.
    pub fn card_received(&mut self, peer: &P) {
        let mut waiting = Vec::new();
        for ((p, principal), round) in &mut self.peers {
            if p != peer {
                continue;
            }
            match round.state {
                RoundState::Idle if std::mem::take(&mut round.card_wanted) => {
                    waiting.push(principal.clone());
                }
                RoundState::Active { .. } => round.card_arrived = true,
                _ => {}
            }
        }
        for principal in waiting {
            self.keyhive_wanted(peer, &principal, None);
        }
    }

    /// A caller gave up waiting. Its waiter is forgotten wherever it is: one that was queued for
    /// the next round no longer asks for it, so **a cancelled waiter never starts or keeps a
    /// follow-up round that nobody holds** (law 9b; the old `KeyhiveSyncWaiterGuard`,
    /// `handle.rs:759`, `hub.rs:1001`). The round already in flight is not aborted: it is the
    /// peer's, other waiters may have been admitted to it, and what it ingests is wanted whoever
    /// asked. A waiter that was already resolved is unknown here, which a late cancel leaves
    /// alone.
    pub fn keyhive_cancelled(&mut self, waiter: Waiter) {
        let cascades = self.planted(Plant::CascadeCancelled);
        for round in self.peers.values_mut() {
            let admitted = round.admitted.remove(&waiter);
            // planted: a cancelled waiter stays queued for the next round, which starts for it
            let queued = !cascades && round.waiting.remove(&waiter);
            if admitted || queued {
                return;
            }
        }
    }

    /// A round ended: with the admission sequence number it covered, or not.
    pub fn round_done(&mut self, now: Instant, call: CallId, result: RoundResult) {
        if self.cancelled.remove(&call) {
            return;
        }
        let Some(key) = self
            .peers
            .iter()
            .find_map(|(key, round)| match round.state {
                RoundState::Active { call: c } | RoundState::Deferred { call: c, .. }
                    if c == call =>
                {
                    Some(key.clone())
                }
                _ => None,
            })
        else {
            panic!("an outcome for a round that is not in flight");
        };
        if self.peers[&key].restart {
            // whatever the outcome (the stop, or an answer that raced it), the round rode a
            // connection that is gone as far as we can tell, so it is run again
            self.rerun_round(&key);
            return;
        }
        match result {
            RoundResult::Done(seq) => {
                let round = self.peers.get_mut(&key).expect("found above");
                round.card_wanted = false;
                // the deferral is sticky: a later report cannot lower what is required
                let required = match round.state {
                    RoundState::Deferred { required, .. } => required.max(seq),
                    _ => seq,
                };
                if required > self.admitted_head {
                    round.state = RoundState::Deferred { call, required };
                } else {
                    self.finish_round(&key, RoundEnd::Reconciled, false);
                }
            }
            RoundResult::Failed(why) => {
                let round = self.peers.get_mut(&key).expect("found above");
                let missing_card = why == RoundFailure::NoContactCard;
                let card_ready = missing_card && round.card_arrived;
                round.card_wanted = missing_card && !card_ready;
                if missing_card {
                    self.drop_retry(&key);
                }
                self.finish_round(&key, RoundEnd::Failed(why), card_ready);
                if !missing_card {
                    self.retry_round(&key, now);
                }
            }
            RoundResult::Cancelled => {
                unreachable!("a round is aborted only by the Hub, which discards its outcome")
            }
        }
    }

    /// The Hub's admission state advanced to `head`.
    pub fn admission_advanced(&mut self, head: u64) {
        self.admitted_head = self.admitted_head.max(head);
        let ready: Vec<(P, L)> = self
            .peers
            .iter()
            .filter_map(|(key, round)| match round.state {
                RoundState::Deferred { required, .. } if required <= self.admitted_head => {
                    Some(key.clone())
                }
                _ => None,
            })
            .collect();
        for key in ready {
            self.finish_round(&key, RoundEnd::Reconciled, false);
        }
    }

    pub fn round_of(&self, peer: &P, principal: &L) -> Option<RoundState> {
        self.peers
            .get(&(peer.clone(), principal.clone()))
            .map(|round| round.state)
    }

    /// Report each round that has been in flight (active, or deferred on the admitted head) for
    /// [`Config::slow_round`], **once per round**. There is deliberately no deadline: a round
    /// may run over a slow network, and an application-level deadline belongs to the caller, who
    /// can drop its wait safely (law 9b). A round that outlives the threshold is suspicious, so
    /// it is reported and waited on (old `KEYHIVE_SYNC_SLOW_ROUND_WARN`, `hub.rs:161-175`,
    /// `report_unresolved_keyhive_round`, `hub.rs:3480`).
    pub(super) fn tick_rounds(&mut self, now: Instant) {
        self.start_retries(now);
        let slow = self.config.slow_round;
        let mut reports = Vec::new();
        for ((peer, principal), round) in &mut self.peers {
            let call = match round.state {
                RoundState::Idle => continue,
                RoundState::Active { call } | RoundState::Deferred { call, .. } => call,
            };
            let Some(started) = round.started else {
                round.started = Some(now);
                continue;
            };
            let age = now.saturating_duration_since(started);
            if !round.slow_reported && age >= slow {
                round.slow_reported = true;
                reports.push(Command::RoundSlow {
                    call,
                    peer: peer.clone(),
                    principal: principal.clone(),
                    age,
                    admitted: round.admitted.len(),
                    waiting: round.waiting.len(),
                });
            }
        }
        self.pending.extend(reports);
    }

    /// When the earliest round in flight that was not reported yet becomes slow, or the earliest
    /// retry of a failed round falls due.
    pub(super) fn rounds_next_due(&self) -> Option<Instant> {
        self.peers
            .values()
            .filter(|round| round.state != RoundState::Idle && !round.slow_reported)
            .filter_map(|round| round.started)
            .map(|started| started + self.config.slow_round)
            .chain(self.retries.next_due())
            .min()
    }

    /// The Hub is the driver of its own retry tasks, so a task it cancelled while it was running
    /// (its round was in flight) has ended as soon as the cancel is made: report it. Settled at
    /// the next clock reading, which the scheduler asks for, and before any key is used again.
    fn settle_retries(&mut self, now: Instant) {
        let stopped: Vec<TaskId> = self.retries.drain_stop_queue().collect();
        for task in stopped {
            assert!(
                self.retries.stopped(now, task).is_none(),
                "nothing waits behind a cancelled retry"
            );
        }
    }

    /// The key's retry task is no longer wanted (a round that failed for want of a contact card
    /// waits for the card instead): drop it, whether it waits out its backoff or its round just
    /// failed.
    fn drop_retry(&mut self, key: &(P, L)) {
        let round = self.peers.get_mut(key).expect("a connected peer");
        match std::mem::replace(&mut round.retry, Retry::None) {
            Retry::None => {}
            Retry::Waiting(_) => assert!(self.retries.cancel(key).is_some()),
            Retry::Running(task) => {
                self.retries.complete(task).expect("the key's current task");
            }
        }
    }

    /// A round failed: make sure the key has a retry task waiting out its backoff.
    fn retry_round(&mut self, key: &(P, L), now: Instant) {
        if self.life != super::Life::Open {
            return;
        }
        self.settle_retries(now);
        let backoff = self.config.sessions.backoff;
        let round = self.peers.get_mut(key).expect("a connected peer");
        round.retry = match round.retry {
            Retry::Waiting(task) => Retry::Waiting(task),
            // the round the task started failed: the next attempt waits twice as long
            Retry::Running(task) => Retry::Waiting(
                self.retries
                    .fail(task, backoff, now)
                    .expect("the task of the key's round is current"),
            ),
            Retry::None => {
                let task = self
                    .retries
                    .replace(now, key.clone(), ())
                    .expect("a key with no task starts one");
                // queued, and handed to us as its driver at once, to fail it into its first wait
                self.retries.drain_spawn_queue().for_each(drop);
                Retry::Waiting(
                    self.retries
                        .fail(task, backoff, now)
                        .expect("the task was just queued"),
                )
            }
        };
    }

    /// Start the round of every retry that fell due. One that falls due while a round of the peer
    /// is in flight (a waiter's, which may yet reconcile and drop the task) waits again.
    fn start_retries(&mut self, now: Instant) {
        self.settle_retries(now);
        self.retries.tick(now);
        let due: Vec<TaskId> = self
            .retries
            .drain_spawn_queue()
            .map(|seed| seed.id)
            .collect();
        for task in due {
            let key = self
                .retries
                .key_of(task)
                .expect("a due task is current")
                .clone();
            let idle = self.peers[&key].state == RoundState::Idle;
            if idle && self.life == super::Life::Open {
                self.start_round(&key, BTreeSet::new());
                self.peers.get_mut(&key).expect("checked").retry = Retry::Running(task);
            } else {
                let again = self
                    .retries
                    .fail(task, self.config.sessions.backoff, now)
                    .expect("the task is current");
                self.peers.get_mut(&key).expect("checked").retry = Retry::Waiting(again);
            }
        }
    }

    pub(super) fn rounds_quiet(&self) -> bool {
        self.cancelled.is_empty()
            && self
                .peers
                .values()
                .all(|round| round.state == RoundState::Idle)
    }

    /// A peer's connection is gone: its round is cancelled and nobody waits on it any more.
    pub(super) fn drop_rounds(&mut self, peer: &P, principal: &L) {
        let Some(round) = self.peers.remove(&(peer.clone(), principal.clone())) else {
            return;
        };
        self.cancel(&round);
        self.retries.cancel(&(peer.clone(), principal.clone()));
        self.resolve(
            round.admitted.into_iter().chain(round.waiting),
            RoundEnd::PeerLost,
        );
    }

    /// Draining: cancel every round in flight, and resolve what waited on it.
    pub(super) fn cancel_rounds(&mut self) {
        let keys: Vec<(P, L)> = self.peers.keys().cloned().collect();
        for key in keys {
            let round = self.peers.get_mut(&key).expect("listed above");
            let state = std::mem::replace(&mut round.state, RoundState::Idle);
            let waiters: Vec<Waiter> = std::mem::take(&mut round.admitted)
                .into_iter()
                .chain(std::mem::take(&mut round.waiting))
                .collect();
            round.restart = false;
            round.notify = false;
            round.retry = Retry::None;
            self.retries.cancel(&key);
            self.cancel_state(state);
            self.resolve(waiters.into_iter(), RoundEnd::Draining);
        }
    }

    fn start_round(&mut self, key: &(P, L), admitted: BTreeSet<Waiter>) {
        self.next_call += 1;
        let call = self.next_call;
        let round = self.peers.get_mut(key).expect("a connected peer");
        round.state = RoundState::Active { call };
        round.admitted = admitted;
        round.started = None;
        round.slow_reported = false;
        round.restart = false;
        round.card_wanted = false;
        round.card_arrived = false;
        self.pending.push(Command::StartRound {
            call,
            peer: key.0.clone(),
            principal: key.1.clone(),
        });
    }

    /// The round ended: resolve its waiters, then start one follow-up if new demand or a card
    /// that arrived during a missing-card round requires it.
    fn finish_round(&mut self, key: &(P, L), end: RoundEnd, card_ready: bool) {
        let round = self.peers.get_mut(key).expect("a connected peer");
        round.state = RoundState::Idle;
        let admitted = std::mem::take(&mut round.admitted);
        let follow_up = if !round.waiting.is_empty() {
            round.notify = false;
            Some(std::mem::take(&mut round.waiting))
        } else if std::mem::take(&mut round.notify) {
            Some(BTreeSet::new())
        } else {
            None
        };
        let reconciled = end == RoundEnd::Reconciled;
        if reconciled {
            match std::mem::replace(&mut round.retry, Retry::None) {
                Retry::None => {}
                Retry::Waiting(_) => {
                    // it waits out its backoff: it runs nowhere, and the key is free at once
                    assert!(self.retries.cancel(key).is_some());
                }
                Retry::Running(task) => {
                    self.retries.complete(task).expect("the key's current task");
                }
            }
        }
        self.resolve(admitted.into_iter(), end);
        // On failure, a plain notification relies on backoff; a just-arrived card or queued
        // waiter has a reason to run immediately.
        match follow_up {
            next if self.life == super::Life::Open
                && (card_ready
                    || next
                        .as_ref()
                        .is_some_and(|next| reconciled || !next.is_empty())) =>
            {
                self.start_round(key, next.unwrap_or_default());
            }
            // (only a Hub that is draining gets here with waiters, and resolves them all)
            Some(next) if self.life != super::Life::Open => {
                self.resolve(next.into_iter(), RoundEnd::Draining);
            }
            Some(_) | None => {}
        }
    }

    /// A connection of the peer ended and others stand. A round in flight went out over one of
    /// them, and which one is not known here: if it was the one that ended, its frames are lost
    /// with it and nothing ever answers it, or fails it (a connection's end is not a failure of
    /// the round to the keyhive protocol), so the peer would never run a round again. The round is
    /// told to stop, and [`rerun_round`](Self::rerun_round) starts its replacement when the stop
    /// is reported (not before: the stopped round's wait on the peer is dropped by then, and the
    /// network allows one round of a peer at a time). A round that is deferred on the admitted
    /// head has completed and is not in flight.
    pub(super) fn restart_round(&mut self, key: &(P, L)) {
        let round = self.peers.get_mut(key).expect("a connected peer");
        if let RoundState::Active { call } = round.state
            && !round.restart
        {
            round.restart = true;
            self.pending.push(Command::CancelRound { call });
        }
    }

    /// The round that was stopped by [`restart_round`](Self::restart_round) is over: a round
    /// starts in its place for everything that waited on it or was queued behind it, and for the
    /// notice alone when nobody waits.
    fn rerun_round(&mut self, key: &(P, L)) {
        let round = self.peers.get_mut(key).expect("a connected peer");
        round.state = RoundState::Idle;
        round.notify = false;
        let mut waiters = std::mem::take(&mut round.admitted);
        waiters.append(&mut round.waiting);
        if self.life == super::Life::Open {
            self.start_round(key, waiters);
        } else {
            self.resolve(waiters.into_iter(), RoundEnd::Draining);
        }
    }

    fn cancel(&mut self, round: &PeerRound) {
        self.cancel_state(round.state);
    }

    fn cancel_state(&mut self, state: RoundState) {
        // a deferred round has completed from the driver's side: there is nothing to cancel
        if let RoundState::Active { call } = state {
            self.cancelled.insert(call);
            self.pending.push(Command::CancelRound { call });
        }
    }

    fn resolve(&mut self, waiters: impl Iterator<Item = Waiter>, end: RoundEnd) {
        if end != RoundEnd::Reconciled && self.planted(Plant::LoseWaiters) {
            // planted: a waiter whose round did not complete is never answered
            return;
        }
        for waiter in waiters {
            self.pending.push(Command::RoundResolved { waiter, end });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Law 17: a promoted connection is current, the one it displaces stays standing, and when the
    /// promoted one ends the newest that remains is current, as for any current connection (law
    /// 14). Without the promotion the third connection's end would hand the peer to the second,
    /// the newest of what was left, instead of the first, the embedder's choice.
    #[test]
    fn promoting_a_connection_makes_it_current_and_leaves_the_displaced_standing() {
        let mut round = PeerRound::new(1);
        round.replace(2);
        round.replace(3);
        assert_eq!(round.current(), 3);

        round.promote(1);
        assert_eq!(round.current(), 1);
        // the displaced one stands: its end is a replaced connection's and changes nothing
        assert!(!round.end(3));
        assert_eq!(round.current(), 1);
        // the promoted one ends: the survivor is current, and the last to end takes the peer
        assert!(!round.end(1));
        assert_eq!(round.current(), 2);
        assert!(round.end(2));
    }

    /// Promoting the current connection changes nothing.
    #[test]
    fn promoting_the_current_connection_changes_nothing() {
        let mut round = PeerRound::new(1);
        round.replace(2);
        round.promote(2);
        assert_eq!(round.current(), 2);
        assert!(!round.end(2));
        assert_eq!(round.current(), 1);
    }
}
