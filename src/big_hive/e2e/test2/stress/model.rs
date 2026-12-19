//! The stress script's model of who may do what: the access the script has made, computed the way
//! the keyhive should compute it, so the owner's keyhive can be judged against it and so the
//! generator only makes changes whose outcome the model states exactly.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;

/// A document's access as the script made it. A document governed by a group is founded with the
/// group as a parent: its members reach it with the power they hold in the group.
#[derive(Clone)]
pub(super) struct DocAcl {
    pub(super) owner: usize,
    pub(super) group: Option<usize>,
    /// What the owner granted directly (the relay's `Relay` standing is one).
    pub(super) direct: BTreeMap<usize, Power>,
}

/// A group, whose owner founded it and is its admin.
#[derive(Clone)]
pub(super) struct GroupAcl {
    pub(super) owner: usize,
    pub(super) members: BTreeMap<usize, Power>,
}

/// One change of access the generator can make, applied to the keyhive by the individual that owns the
/// document or group.
#[derive(Debug, Clone, Copy)]
pub(super) enum AclOp {
    Grant {
        doc: usize,
        node: usize,
        power: Power,
    },
    Revoke {
        doc: usize,
        node: usize,
    },
    GroupAdd {
        group: usize,
        node: usize,
        power: Power,
    },
    GroupRemove {
        group: usize,
        node: usize,
    },
}

#[derive(Clone, Default)]
pub(super) struct Acl {
    pub(super) nodes: usize,
    pub(super) docs: Vec<DocAcl>,
    pub(super) groups: Vec<GroupAcl>,
    /// The relays (individuals of the relay hive), whose own identities hold `Relay` standing and
    /// no more.
    pub(super) relays: BTreeSet<usize>,
    /// Every (document, node) that ever held a reader's power. A node in this set with no power
    /// now has lost its access, and is never regranted: that keeps "after its revocation" exact.
    pub(super) ever: BTreeSet<(usize, usize)>,
}

impl Acl {
    pub(super) fn effective(&self, doc: usize, node: usize) -> Option<Power> {
        let doc = &self.docs[doc];
        if node == doc.owner {
            return Some(Power::Admin);
        }
        let direct = doc.direct.get(&node).copied();
        if self.relays.contains(&node) {
            return direct;
        }
        let through_group = doc
            .group
            .and_then(|group| self.groups[group].members.get(&node).copied());
        [direct, through_group]
            .into_iter()
            .flatten()
            .max_by_key(|power| power.rank())
    }

    pub(super) fn may_read(&self, doc: usize, node: usize) -> bool {
        self.effective(doc, node).is_some_and(Power::is_reader)
    }

    pub(super) fn may_edit(&self, doc: usize, node: usize) -> bool {
        self.effective(doc, node).is_some_and(Power::is_editor)
    }

    pub(super) fn lost(&self, doc: usize, node: usize) -> bool {
        self.ever.contains(&(doc, node)) && self.effective(doc, node).is_none()
    }

    pub(super) fn lost_pairs(&self) -> Vec<(usize, usize)> {
        self.ever
            .iter()
            .copied()
            .filter(|&(doc, node)| self.effective(doc, node).is_none())
            .collect()
    }

    /// Whether the generator may make `op`: it must not regrant a node that lost a document, and
    /// it only revokes a node that holds the document by a direct grant alone (a node that also
    /// reaches it through a group keeps it, and what the keyhive does with such a revoke is not
    /// the stress's business).
    pub(super) fn allows(&self, op: AclOp) -> bool {
        let is_relay = |node| self.relays.contains(&node);
        match op {
            AclOp::Grant { doc, node, .. } => {
                let d = &self.docs[doc];
                node != d.owner
                    && !is_relay(node)
                    && !d.direct.contains_key(&node)
                    && !self.lost(doc, node)
            }
            AclOp::Revoke { doc, node } => {
                let d = &self.docs[doc];
                d.direct.contains_key(&node)
                    && !is_relay(node)
                    && d.group
                        .is_none_or(|group| !self.groups[group].members.contains_key(&node))
            }
            AclOp::GroupAdd { group, node, .. } => {
                node != self.groups[group].owner
                    && !is_relay(node)
                    && !self.groups[group].members.contains_key(&node)
                    && self
                        .docs
                        .iter()
                        .enumerate()
                        .filter(|(_, doc)| doc.group == Some(group))
                        .all(|(index, _)| !self.lost(index, node))
            }
            AclOp::GroupRemove { group, node } => {
                self.groups[group].members.contains_key(&node) && node != self.groups[group].owner
            }
        }
    }

    pub(super) fn apply(&mut self, op: AclOp) {
        match op {
            AclOp::Grant { doc, node, power } => {
                self.docs[doc].direct.insert(node, power);
            }
            AclOp::Revoke { doc, node } => {
                self.docs[doc].direct.remove(&node);
            }
            AclOp::GroupAdd { group, node, power } => {
                self.groups[group].members.insert(node, power);
            }
            AclOp::GroupRemove { group, node } => {
                self.groups[group].members.remove(&node);
            }
        }
        self.note_readers();
    }

    pub(super) fn note_readers(&mut self) {
        for doc in 0..self.docs.len() {
            for node in 0..self.nodes {
                if self.may_read(doc, node) {
                    self.ever.insert((doc, node));
                }
            }
        }
    }
}

/// What the script knows of one document beyond its access.
pub(super) struct Ledger {
    pub(super) id: DocumentId,
    /// The token of every acknowledged write, and the node that made it.
    pub(super) tokens: BTreeMap<String, usize>,
    /// Per revoked node: the tokens of writes made after the writer's own keyhive knew of the
    /// revocation, which the revoked node must never hold.
    pub(super) poison: BTreeMap<usize, BTreeSet<String>>,
    /// Per write: the tokens its writer's live copy held when it was made, its causal ancestry.
    pub(super) pre: BTreeMap<String, BTreeSet<String>>,
    /// Per revoked node: the tokens the owner's copy held when it revoked, which is what the
    /// revocation's retain watermark names; the revoked node's other changes are withheld.
    pub(super) retained: BTreeMap<usize, BTreeSet<String>>,
    /// Bursts whose writer was killed before it was answered. Their outcome is unknown (the commit
    /// may have landed before the reply, or not), so no reader is owed them, but a burst is one
    /// write: once the readers are quiet each holds all of its tokens or none of them.
    pub(super) unknown: Vec<Unknown>,
}

/// A burst whose outcome the script never learned: see [`Ledger::unknown`].
pub(super) struct Unknown {
    pub(super) writer: usize,
    pub(super) tokens: BTreeSet<String>,
}

impl Ledger {
    /// The tokens of acknowledged writes that readers are not owed, because the hive withholds
    /// the change that carries them (ADR 070, decision 5): a revoked author's change applies only
    /// if its revoker had seen it when it revoked (`retained`: what the owner held then), and a
    /// held-back change stalls its descendants, honest ones included. A write's ancestry is what
    /// its writer's copy held when it made it (`pre`), so a token is withheld when its writer was
    /// revoked and the owner had not seen it, or when anything its writer's copy held was
    /// withheld. Tokens are numbered in the order they were made, so one pass in that order sees
    /// every ancestor before its descendants.
    pub(super) fn withheld(&self, revoked: impl Fn(usize) -> bool) -> BTreeSet<String> {
        let mut ordered: Vec<(&String, &usize)> = self.tokens.iter().collect();
        ordered.sort_by_key(|(token, _)| {
            token[1..]
                .parse::<u64>()
                .expect("a token is `w` and its number")
        });
        let mut withheld = BTreeSet::new();
        for (token, &writer) in ordered {
            let unseen = revoked(writer)
                && self
                    .retained
                    .get(&writer)
                    .is_none_or(|seen| !seen.contains(token));
            let stalled = self
                .pre
                .get(token)
                .is_some_and(|pre| !pre.is_disjoint(&withheld));
            if unseen || stalled {
                withheld.insert(token.clone());
            }
        }
        withheld
    }
}
