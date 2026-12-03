//! What the Hub knows when it starts a machine ([`Start`]), and the automerge actor of each writer
//! of the document it hands it ([`ActorOf`]).

use std::sync::Arc;

use automerge::ActorId;
use big_automata_rpc_core::Rev;
use keyhive_core::principal::individual::id::IndividualId;

use super::Epoch;

/// The automerge actor of each writer of a document, as the Hub knows it when it starts a
/// machine ([`Start::actors`](super::Start::actors)): a pure lookup, the same answer every time it
/// is asked for one writer.
#[derive(Clone)]
pub struct ActorOf(Arc<dyn Fn(IndividualId) -> ActorId + Send + Sync>);

impl ActorOf {
    pub fn new(of: impl Fn(IndividualId) -> ActorId + Send + Sync + 'static) -> Self {
        Self(Arc::new(of))
    }

    pub fn of(&self, by: IndividualId) -> ActorId {
        (self.0)(by)
    }
}

impl std::fmt::Debug for ActorOf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ActorOf(..)")
    }
}

/// What the Hub knows when it starts a machine.
#[derive(Debug, Clone)]
pub struct Start {
    /// Distinguishes this machine from every earlier one of the document; handles carry it.
    pub generation: u64,
    /// The automerge actor each writer's changes are made under: for every individual that
    /// writes the document, the Hub's base actor for the pair (the same one every machine of the
    /// document starts that writer under), or the actor the Hub derived for it after an undecided
    /// commit by that writer. Reusing a base is safe because a change is persisted before it is
    /// applied, so the machine that hydrates holds the writer's last change and continues its
    /// sequence, when it holds it: a read that gives it a change of a writer's actor that the
    /// document does not apply (it waits behind a withheld change or one whose key is missing)
    /// makes it ask for another actor for that writer too. After a commit by a writer that failed
    /// or was left undecided the machine asks for another actor for that writer
    /// ([`Command::NewActor`](super::Command::NewActor)): the commit may have landed after all, and the writer's next
    /// change must not repeat its sequence number. One live document serves every writer: it
    /// takes the writer's actor before each of that writer's changes. (The machine takes no
    /// randomness, so a simulation replays: the lookup is a pure function.)
    pub actors: ActorOf,
    pub readable: bool,
    /// Whether the document is in the node's heads scope ([`crate::scope`]): only then does the
    /// machine owe a frontier, so only then does it hydrate for one and publish one.
    pub heads: bool,
    /// The tree's revision now.
    pub known_rev: Rev,
    /// The revision the document's published frontier reflects.
    pub frontier_rev: Rev,
    /// The document's key epoch now ([`Epoch`]).
    pub epoch: Epoch,
    /// The key epoch the document's published frontier was materialized at. Never ahead of
    /// `epoch` (the Hub reads the frontier before the epoch, and the epoch only grows).
    pub frontier_epoch: Epoch,
}
