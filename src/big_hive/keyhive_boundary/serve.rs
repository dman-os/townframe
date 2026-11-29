//! Serving a peer's keyhive round: the reads of our keyhive that `subduction_keyhive`'s
//! `KeyhiveAccess` makes, as one shared-lock call of the [machine](super). See the parent module
//! for the protocol and the laws (3 and 11 are this call's).
//!
//! A round asks what events it should send a peer (`EventsForAgent`, `AllAgentEvents`), whether
//! an agent is known (`IsKnownAgent`), how much we hold (`TotalOps`, `PendingEventHashes`), our
//! own signature over a payload (`SignBytes`) and our contact card. The request is a typed enum,
//! one variant per read, because the machine's only interest in it is the lock: a serve is a
//! keyhive call like a decryption, so it holds the shared lock while out, waits behind a queued
//! or running locked operation, and a locked operation waits for it. The reads come from the
//! store's rows through keyhive's lazy hydrate, and name no document, so a serve needs no
//! [`Command::Hydrate`] and loads nothing the machine would have to track: the documents the
//! machine holds loaded are the ones its own hydrations and locked operations loaded.
//!
//! Not served: `to_archive` and `ingest_archive`. An archive is a second serialization of the
//! whole keyhive (it holds this replica's secret keys) and loading it hydrates every document,
//! and the hive's store is durable by itself, so no round needs it.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::*;

/// A keyhive event's hash, as `subduction_keyhive` names it.
pub type EventHash = [u8; 32];

/// The 32 bytes of an agent's identifier.
pub type AgentId = [u8; 32];

/// What a peer's round reads of our keyhive. The answer is the [`Served`] variant of the same
/// name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServeRequest {
    /// How many operations we hold.
    TotalOps,
    /// The hashes of the events waiting for their dependencies.
    PendingEventHashes,
    /// Whether the agent is us or an individual, document or group we know.
    IsKnownAgent(AgentId),
    /// Whether the id is an individual this keyhive holds the prekeys of (a card was received, or
    /// it is us), and not another kind of subject.
    IsKnownIndividual(AgentId),
    /// The events the agent is sent, keeping only those in `within` if it is given.
    EventsForAgent {
        agent: AgentId,
        within: Option<BTreeSet<EventHash>>,
    },
    /// The hashes of the events `EventsForAgent` would return.
    EventHashesForAgent(AgentId),
    /// Every event each agent is sent, with each event once, leaving out the hashes in `skip`.
    AllAgentEvents { skip: BTreeSet<EventHash> },
    /// Sign the payload as us.
    SignBytes(Vec<u8>),
    /// Our own contact card, as it is now (nothing is rotated).
    ContactCard,
}

/// What [`ServeRequest::AllAgentEvents`] answers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentEvents {
    /// Distinct events by hash, leaving out the hashes asked to skip.
    pub events: Vec<(EventHash, Vec<u8>)>,
    /// For each agent, the hashes of every event it is sent, skipped ones included.
    pub agent_hashes: BTreeMap<AgentId, BTreeSet<EventHash>>,
}

/// The answer to a [`ServeRequest`], the variant naming the request it answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Served {
    TotalOps(u64),
    PendingEventHashes(Vec<EventHash>),
    IsKnownAgent(bool),
    IsKnownIndividual(bool),
    EventsForAgent(BTreeMap<EventHash, Vec<u8>>),
    EventHashesForAgent(BTreeSet<EventHash>),
    AllAgentEvents(AgentEvents),
    SignBytes(Vec<u8>),
    ContactCard(Vec<u8>),
}

impl KeyhiveBoundary {
    /// Serve `request`. The caller's `call` is echoed by the [`Command::Served`] answer, which is
    /// all the answer is routed by, so the caller keeps its calls unique.
    pub fn serve(&mut self, call: CallId, request: ServeRequest) {
        if self.trapped {
            return;
        }
        self.serving_held.push_back((call, request));
    }

    /// A [`Command::Serve`] ended. It reports `Done`, `Refused` (keyhive could not do what was
    /// asked, such as signing) or `StoreFailed`.
    pub fn served(&mut self, call: CallId, ended: Ended<Served>) {
        if self.trapped {
            return;
        }
        let ask = self
            .serving
            .remove(&call)
            .expect("an answer to a serve in flight");
        #[cfg(test)]
        let ask = if self.plant == Some(Plant::ServeAnswersWrongCall) {
            call
        } else {
            ask
        };
        let outcome = match ended {
            Ended::Done(served) => Outcome::Done(served),
            Ended::Refused => Outcome::Failed,
            Ended::StoreFailed => return self.trap(Step::Serve),
            Ended::Cancelled => panic!("a serve is not cancelled"),
        };
        self.pending.push(Command::Served { call: ask, outcome });
    }

    /// Issue every held serve: they hydrate nothing and need no ordering among themselves.
    pub(super) fn issue_serving(&mut self) {
        for (ask, request) in std::mem::take(&mut self.serving_held) {
            let call = self.fresh_call();
            self.serving.insert(call, ask);
            self.pending.push(Command::Serve { call, request });
        }
    }
}
