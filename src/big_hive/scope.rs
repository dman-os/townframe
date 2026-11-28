//! Which group parts a node materializes and publishes automerge heads for. A relay, especially,
//! holds access to far more documents than it cares to keep up to date; the scope is how it says
//! which group parts it does, so the work of hydrating a document and publishing its heads is done
//! only for the documents in them. It is `big_repo`'s `WorkerGroupScope` (`runtime2/types.rs:498`,
//! knobs `automerge_frontier_group_scope`, `causal_checkpoint_group_scope` and
//! `group_part_group_scope` of `Config`, `lib.rs:221-226`), and its runtime handle
//! (`set_automerge_frontier_group_scope`, `lib.rs:615`) as [`ScopeCell`].
//!
//! # What a scope says
//!
//! [`GroupScope::All`] is every document the node can read, the default, and what every node keeps
//! unless it chooses otherwise. [`GroupScope::Parts`] is only the documents whose tree object is a
//! member of at least one of the listed group parts (a group part is the part of a keyhive
//! principal: [`group_part`]); `Parts(∅)` admits nothing, which is how the work is turned off.
//! Membership is read from the part store, whose group-part rows the keyhive driver writes in the
//! transaction of the membership change that made them, so the answer follows the live keyhive
//! state with no worker to race (the old workers asked keyhive for the groups containing a
//! document at event time for the same reason, `automerge_frontier_worker.rs:1131`).
//!
//! # What a scoped-out document still does
//!
//! It is stored and relayed as any other: its tree arrives, its sedimentree heads are published to
//! the group parts peers replay, and a peer is served it by the same policy. What it does not do:
//!
//! - **It is never hydrated for its heads.** The Hub starts a Document for a stale document to
//!   catch it up only if the document is in scope; a document that is out of scope owes the node
//!   nothing, however far its tree is ahead of its heads ([`Hub`](crate::hub::Hub)'s catch-up).
//!   A Document that runs anyway, because a caller holds a handle on it or an interest, serves
//!   that caller and nothing more.
//! - **It never publishes heads.** A Document that is out of scope neither starts a publication
//!   nor puts an automerge heads row in its commits ([`Document::heads_moved`](crate::document::Document::heads_moved)),
//!   and the [executor](crate::executor) refuses a heads row for a document out of scope
//!   ([`AutomergeHeadsOutcome::OutOfScope`](crate::executor::AutomergeHeadsOutcome)), so a publication that
//!   was in flight when the scope narrowed cannot land after it. The heads object of a document
//!   is a member of the automerge-heads-scope part ([`automerge_heads_part`](crate::executor::automerge_heads_part)) of
//!   its in-scope group parts only.
//!
//! # Changing the scope
//!
//! The scope is a [`ScopeCell`] the hive holds ([`BigHive::set_heads_scope`](crate::BigHive::set_heads_scope)),
//! and the executor, the keyhive driver and the catalog read it. A change is the Hub driver's
//! [`HubHandle::scope_moved`](crate::hub::driver::HubHandle::scope_moved): it reads where every
//! document stands again, as it does for a keyhive epoch move, and hands the Hub one
//! [`EpochMove`](crate::hub::EpochMove) each. A document that *entered* the scope and is stale is
//! caught up (so its Document starts and publishes); one that *left* it stops being caught up, a
//! running Document is told ([`Notice::heads`](crate::hub::Notice)) and stops publishing, and the
//! heads already published are retracted ([`Backend::align_heads`](crate::backend::Backend::align_heads):
//! a heads object leaves the automerge-heads-scope parts of the group parts that left the scope, and
//! its payload is dropped when none is left). Scope changes are rare (a relay's client churn), so
//! the enumeration of every document is the cost, as it was for the old worker's rescan
//! (`on_scope_changed`, `automerge_frontier_worker.rs:1035`).
//!
//! # Laws
//!
//! 1. **A scoped-out document is never hydrated for its heads.** The Hub never starts a Document
//!    for catch-up of a document that is out of scope.
//! 2. **A scoped-out document never publishes heads.** A Document that is out of scope issues no
//!    publication and no heads row, and the executor writes none for it.
//! 3. **A change of scope starts or stops the work.** A document that enters the scope and is
//!    stale is caught up; one that leaves it is no longer, and what it had published is retracted.
//!
//! # The other two scopes of the old `Config`
//!
//! - **The causal checkpoint** lives in the Document (the causal decrypt lane): the Document takes
//!   the scope as an input and a document out of the scope neither materializes nor checkpoints
//!   its causal cover. The question to ask is the same ([`Catalog::heads`](crate::hub::driver::Catalog::heads)
//!   answers it for the heads scope; the checkpoint's is another cell of the same type).
//! - **The group part** is not a scope here. In the old runtime a worker maintained the group
//!   parts, so it could be told which to maintain. Here the keyhive driver writes the memberships
//!   in the transaction of the keyhive operation that changes them, from the Keyline, and what
//!   peers are served is exactly that membership: a relay narrowing it would serve fewer documents
//!   than its policy admits. What a scope can save there is only the heads memberships, which
//!   follow the heads scope ([`write_parts`](crate::keyhive_driver)).

use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::PartKey;
use keyhive_crypto::identifier::Identifier;
use tokio::sync::watch;

/// The group part of a keyhive principal: the part its documents are members of, which the
/// principal's access to is what lets it be served them.
pub fn group_part(principal: Identifier) -> PartKey {
    PartKey::new(&principal.to_bytes())
}

/// Which group parts' documents a node does a kind of work for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum GroupScope {
    /// Every document. The default.
    #[default]
    All,
    /// Only the documents that are members of at least one of these group parts.
    Parts(BTreeSet<PartKey>),
}

impl GroupScope {
    /// A scope of the parts of these keyhive principals.
    pub fn groups(principals: impl IntoIterator<Item = Identifier>) -> Self {
        Self::Parts(principals.into_iter().map(group_part).collect())
    }

    /// A scope that admits no document: the work is off.
    pub fn nothing() -> Self {
        Self::Parts(BTreeSet::new())
    }

    /// Whether a document that is a member of `parts` is in the scope.
    pub fn admits<'a>(&self, parts: impl IntoIterator<Item = &'a PartKey>) -> bool {
        match self {
            Self::All => true,
            Self::Parts(scope) => parts.into_iter().any(|part| scope.contains(part)),
        }
    }

    /// Whether the group part `part` is in the scope.
    pub fn admits_part(&self, part: &PartKey) -> bool {
        match self {
            Self::All => true,
            Self::Parts(scope) => scope.contains(part),
        }
    }
}

/// A scope that can be changed while the hive runs. Clones share it: [`set`](Self::set) on one is
/// seen by every [`watch`](Self::watch) of every clone. A watch reads the scope as it is at each
/// read, and is the same shape as the old `GroupScopeHandle`
/// (`big_repo/runtime2/types.rs:573`).
#[derive(Debug, Clone)]
pub struct ScopeCell(Arc<watch::Sender<GroupScope>>);

impl ScopeCell {
    pub fn new(initial: GroupScope) -> Self {
        Self(Arc::new(watch::channel(initial).0))
    }

    /// Make `scope` the scope. Whether it was a change.
    pub fn set(&self, scope: GroupScope) -> bool {
        self.0.send_if_modified(|current| {
            let changed = *current != scope;
            if changed {
                *current = scope;
            }
            changed
        })
    }

    /// The scope as of this call.
    pub fn get(&self) -> GroupScope {
        self.0.borrow().clone()
    }

    /// A reader of the scope, for what holds it past this call.
    pub fn watch(&self) -> ScopeWatch {
        ScopeWatch(self.0.subscribe())
    }
}

/// A reader of a [`ScopeCell`]. A scope that is never set (a stand-in's) stays what it was made as.
#[derive(Debug, Clone)]
pub struct ScopeWatch(watch::Receiver<GroupScope>);

impl Default for ScopeWatch {
    /// [`GroupScope::All`], for good.
    fn default() -> Self {
        Self::fixed(GroupScope::All)
    }
}

impl ScopeWatch {
    /// A scope that is `scope` for good, which a test or a stand-in uses.
    pub fn fixed(scope: GroupScope) -> Self {
        Self(watch::channel(scope).1)
    }

    /// Whether the scope is [`GroupScope::All`] as of this call, which needs no part to be read.
    pub fn is_all(&self) -> bool {
        *self.0.borrow() == GroupScope::All
    }

    /// [`GroupScope::admits`] as of this call, without copying the scope.
    pub fn admits<'a>(&self, parts: impl IntoIterator<Item = &'a PartKey>) -> bool {
        self.0.borrow().admits(parts)
    }

    /// [`GroupScope::admits_part`] as of this call, without copying the scope.
    pub fn admits_part(&self, part: &PartKey) -> bool {
        self.0.borrow().admits_part(part)
    }
}
