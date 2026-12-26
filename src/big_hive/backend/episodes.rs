//! A group may already have lost a member when a document comes under it. The old
//! revocation cannot name the document. Applying that silence to a later independent
//! grant would wipe the edit and everything built on it even when a direct document
//! revocation explicitly retained both. Resolve this per item, not per document.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use keyhive_crypto::identifier::Identifier;
use keyline::certificate::CertificateId;
use keyline::power::Power;
use sedimentree_core::loose_commit::id::CommitId;

use super::Standing;
use super::epochs::Epochs;
use super::routes::Routes;

impl Routes {
    /// Only a mixed verdict (a silent group removal and a signed document watermark)
    /// needs epoch evidence. `None` asks the caller to load it once for the document.
    pub(super) fn standing(
        &self,
        document: Identifier,
        author: Identifier,
        epochs: Option<&Epochs>,
    ) -> Option<Standing> {
        let cuts = self.qualifying(document, author);
        let mut named = Vec::new();
        let mut silent = Vec::new();
        let mut direct = Vec::new();
        for (id, cut) in cuts {
            let target = self
                .state
                .delegation(&cut.revoke)
                .expect("a qualifying cut targets a known delegation")
                .payload();
            let heads = cut.retain.get(&document);
            tracing::debug!(target: "canary_history", ?document, ?author,
                delegation = ?cut.revoke, revocation = ?id, ?heads, "signed cut");
            if let Some(heads) = heads {
                if heads.as_slice().is_empty() {
                    return Some(Standing::Unnamed);
                }
                named.push(
                    heads
                        .as_slice()
                        .iter()
                        .copied()
                        .map(CommitId::new)
                        .collect(),
                );
                if target.subject == document && target.audience == author {
                    direct.push((id, cut.revoke));
                }
            } else if target.subject == document {
                return Some(Standing::Unnamed);
            } else {
                silent.push((id, cut.revoke));
            }
        }
        if named.is_empty() {
            return Some(Standing::Unnamed);
        }
        if silent.is_empty() {
            return Some(Standing::Cut(named));
        }
        if direct.is_empty() {
            return Some(Standing::Unnamed);
        }
        // Many rotations inherit the same certificate set. Evaluate each set once.
        let mut checked = BTreeMap::new();
        let mut origins = BTreeSet::new();
        for (origin, cited) in epochs?.origins() {
            let qualifies = checked.entry(cited).or_insert_with(|| {
                let known = |id: &CertificateId| cited.contains(&id.to_bytes());
                let at_key = self
                    .state
                    .subset(self.certificate_ids.iter().filter(|id| known(id)));
                // The credential is the Sedimentree signer's, not the issuer of the
                // encryption key. Require a corresponding direct cut *after* this key.
                let direct_edit = direct.iter().any(|(id, grant)| {
                    !known(&CertificateId::Revocation(*id))
                        && at_key.conveyed_power(grant).is_some_and(Power::is_editor)
                });
                if direct_edit {
                    return silent.iter().all(|(id, grant)| {
                        if known(&CertificateId::Revocation(*id)) {
                            return true;
                        }
                        // Before sharing: require a positively witnessed direct Edit and
                        // no role supporting this grant in the key's view. A later heal
                        // of an existing path is not a new, unrelated group.
                        let edge = self.state.delegation(grant).expect("known grant").payload();
                        edge.citation.is_none()
                            && !known(&CertificateId::Delegation(*grant))
                            && at_key.positive_power(document, edge.subject).is_none()
                    });
                }
                // A Read -> Edit upgrade need not change the reader set. In that case
                // require affirmative evidence for every old removal. Replay the cuts
                // already cited against *all* grants: a downgraded reader must not get
                // past the earlier Edit cut by using a new encryption key.
                if !silent
                    .iter()
                    .all(|(id, _)| known(&CertificateId::Revocation(*id)))
                    || !at_key
                        .effective_power(document, author)
                        .is_some_and(|power| power >= Power::Read)
                {
                    return false;
                }
                let upgraded = self.state.subset(
                    self.certificate_ids
                        .iter()
                        .filter(|id| matches!(id, CertificateId::Delegation(_)) || known(id)),
                );
                direct.iter().any(|(id, grant)| {
                    !known(&CertificateId::Revocation(*id))
                        && upgraded.conveyed_power(grant).is_some_and(Power::is_editor)
                })
            });
            if *qualifies {
                origins.insert(origin);
            }
        }
        Some(if origins.is_empty() {
            Standing::Unnamed
        } else {
            Standing::Witnessed {
                cuts: named,
                origins,
            }
        })
    }
}
