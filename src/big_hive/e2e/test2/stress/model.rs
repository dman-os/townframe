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
    /// Every (group, node) the owner removed and has not re-added at the same power. The group
    /// delegation that reached the node is revoked by a certificate whose `retain` names no
    /// document (a revocation about a group is issued over the group, not over each document it
    /// governs), so the hive judges the node's content on every document the group governs by a
    /// watermark it does not have: `Standing::Unnamed`, all of it withheld. A document the group
    /// governs and that was founded *after* the removal is in that set too, because the group's
    /// closure still holds the dead delegation. That is the fail-closed rule as it stands (the
    /// open question is whether a removal that predates a document's founding should cut it at
    /// all); the model follows the rule so the settle judges the hive against documented
    /// behaviour instead of against an ideal.
    pub(super) removed: BTreeSet<(usize, usize)>,
    /// The power the removal took away, per (group, node). A re-add at the same power re-issues
    /// the identical delegation and cites the revocation it is issued past, which heals it; a
    /// re-add at another power is a different delegation and heals nothing (documented residual).
    pub(super) removed_power: BTreeMap<(usize, usize), Power>,
}

/// How the keyline judges `node`'s content on a document when `node` is not an editor of it now.
/// The three cases of `big_hive::backend::Standing` the content layer can act on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Cut {
    /// Holds `Edit` now: everything it wrote applies.
    Editor,
    /// Held `Edit` and lost it through a certificate that names the document's heads: content
    /// before the watermark applies, content after it (or the revoker had not seen) does not.
    Named,
    /// Held `Edit` and lost it through a certificate that names no watermark for the document
    /// (a group removal, a cascade): none of its content applies.
    Unnamed,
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

    /// The standing the hive gives `node`'s content on `doc`: `Edit` now, a named watermark, or
    /// none named (see [`Acl::removed`]).
    pub(super) fn cut(&self, doc: usize, node: usize) -> Cut {
        if self.may_edit(doc, node) {
            return Cut::Editor;
        }
        match self.docs[doc].group {
            Some(group) if self.removed.contains(&(group, node)) => Cut::Unnamed,
            _ => Cut::Named,
        }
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
                // a same-power re-add re-issues the identical delegation past the revocation, so
                // the hive exempts it and everything the node wrote before the removal applies
                if self.removed_power.get(&(group, node)) == Some(&power) {
                    self.removed.remove(&(group, node));
                }
            }
            AclOp::GroupRemove { group, node } => {
                if let Some(power) = self.groups[group].members.remove(&node) {
                    self.removed_power.insert((group, node), power);
                    self.removed.insert((group, node));
                }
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
    /// cut and the owner had not seen it, or when anything its writer's copy held was withheld.
    /// Tokens are numbered in the order they were made, so one pass in that order sees every
    /// ancestor before its descendants.
    ///
    /// `cut` says which of the two rules applies: a named watermark keeps what the owner held at
    /// the revocation (and only that), while a revocation that names no watermark keeps nothing
    /// from that author, retained or not. Treating an unnamed cut as if its watermark were the
    /// owner's copy excused content the hive cuts by design, and the settle then waited for it.
    pub(super) fn withheld(&self, cut: impl Fn(usize) -> Cut) -> BTreeSet<String> {
        let mut ordered: Vec<(&String, &usize)> = self.tokens.iter().collect();
        ordered.sort_by_key(|(token, _)| {
            token[1..]
                .parse::<u64>()
                .expect("a token is `w` and its number")
        });
        let mut withheld = BTreeSet::new();
        for (token, &writer) in ordered {
            let unseen = match cut(writer) {
                Cut::Editor => false,
                Cut::Unnamed => true,
                Cut::Named => self
                    .retained
                    .get(&writer)
                    .is_none_or(|seen| !seen.contains(token)),
            };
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
