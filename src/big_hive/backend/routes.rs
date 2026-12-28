//! Which revocations cut a former editor's history. Keyline computes standing; the content
//! layer additionally needs the witnesses of positive Edit standing, including routes that
//! are no longer live. All queries here are over a single verified document closure.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use keyhive_core::content::heads::ContentHeads;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyline::certificate::CertificateId;
use keyline::certificate::VerifiedCertificate;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline::revocation::Revocation;
use keyline::revocation::RevocationId;
use keyline_memory::state::State;

use crate::cipher::Ref;

type Grant = Digest<Delegation>;

pub(super) struct Routes {
    pub(super) state: State<ContentHeads<Ref>>,
    pub(super) certificate_ids: BTreeSet<CertificateId>,
    /// By audience, only grants whose issuer could positively convey Edit.
    incoming: BTreeMap<Identifier, Vec<Grant>>,
    healed: BTreeSet<Grant>,
}

impl Routes {
    pub(super) fn new(closure: Vec<VerifiedCertificate<ContentHeads<Ref>>>) -> Self {
        let mut state = State::new();
        let certificate_ids = closure.iter().map(VerifiedCertificate::id).collect();
        state.insert_all(closure);
        let mut routes = Self {
            state,
            certificate_ids,
            incoming: BTreeMap::new(),
            healed: BTreeSet::new(),
        };
        let state = &routes.state;
        let mut cited_cuts = Vec::new();
        for id in &routes.certificate_ids {
            let CertificateId::Delegation(id) = id else {
                continue;
            };
            let signed = state.delegation(id).expect("indexed grant");
            let grant = signed.payload();
            if !grant.power.is_editor()
                || !state
                    .positive_power(grant.subject, signed.issuer())
                    .is_some_and(Power::is_editor)
            {
                continue;
            }
            routes.incoming.entry(grant.audience).or_default().push(*id);

            // Keyline's citation rule 3: any revocation of the same delegation serves.
            // A citation alone proves nothing. Only a positive Edit re-grant to the same
            // audience over the same subject separates the two watermark episodes.
            if let Some(cited) = grant.citation.and_then(|id| state.revocation(&id))
                && let Some(old) = state.delegation(&cited.payload().revoke)
                && old.payload().subject == grant.subject
                && old.payload().audience == grant.audience
            {
                cited_cuts.push((old.digest(), cited.issuer()));
            }
        }
        // Coverage depends on the complete incoming index. A stranger's signature
        // cannot start a new episode merely because a later grant cites it.
        for (grant, issuer) in cited_cuts {
            if routes.covers(grant, issuer) {
                routes.healed.insert(grant);
            }
        }
        routes
    }

    /// Walk Keyline's positive rules backwards. To get Edit over S via a grant about T,
    /// both T over S (role supply) and the signer over T (issuer authority) must have Edit.
    /// Follow both premises, not just memberships: the latter finds cascade cuts. Keep the
    /// subject in each goal so a signer's unrelated authority cannot justify a grant.
    fn grants(&self, subject: Identifier, audience: Identifier) -> BTreeSet<Grant> {
        let mut goals = vec![(subject, audience)];
        let mut visited = BTreeSet::new();
        let mut grants = BTreeSet::new();
        while let Some((root, node)) = goals.pop() {
            if root == node || !visited.insert((root, node)) {
                continue;
            }
            for id in self.incoming.get(&node).into_iter().flatten() {
                let signed = self.state.delegation(id).expect("indexed grant");
                let role = signed.payload().subject;
                if self
                    .state
                    .positive_power(root, role)
                    .is_some_and(Power::is_editor)
                {
                    grants.insert(*id);
                    goals.push((root, role));
                    goals.push((role, signed.issuer()));
                }
            }
        }
        grants
    }

    /// The audience may resign. Otherwise the revoker must administer a node of an Edit
    /// derivation to the issuer, not merely a member of the subject. The nodes are the
    /// subject itself and the audiences of the grants in that derivation. Positive Admin
    /// includes a key over itself, so the issuer always covers its own grant.
    fn covers(&self, id: Grant, revoker: Identifier) -> bool {
        let signed = self.state.delegation(&id).expect("indexed grant");
        let grant = signed.payload();
        let administers = |node| self.state.positive_power(node, revoker) == Some(Power::Admin);
        revoker == grant.audience
            || administers(grant.subject)
            || administers(signed.issuer())
            || self
                .grants(grant.subject, signed.issuer())
                .iter()
                .any(|edge| {
                    administers(
                        self.state
                            .delegation(edge)
                            .expect("indexed grant")
                            .payload()
                            .audience,
                    )
                })
    }

    /// All unhealed cuts, including those whose retain map omits this document.
    pub(super) fn qualifying(
        &self,
        document: Identifier,
        author: Identifier,
    ) -> Vec<(Digest<RevocationId>, &Revocation<ContentHeads<Ref>>)> {
        let mut cuts = Vec::new();
        for grant in self.grants(document, author).difference(&self.healed) {
            for id in self.state.revocations_of(grant) {
                let signed = self.state.revocation(&id).expect("indexed revocation");
                if self.covers(*grant, signed.issuer()) {
                    cuts.push((id, signed.payload()));
                }
            }
        }
        cuts
    }
}
