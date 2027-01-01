//! The Keyline's certificate reads, for a caller that keeps its own projection of who may do what
//! (cabinet's drawer listing, ADR 073): who stands over a node now, who signed each grant about it
//! or into it, and a durable walk of every certificate the hive holds.
//!
//! [`BigHive::members_of`] answers "who can reach this"; these answer the questions a listing
//! must ask on top of that. A listing rests on *who signed* a supply, and whether that signer still
//! stands where the listing's rules need it to, which `members_of` folds away:
//!
//! - [`standing`](BigHive::standing): the power each key holds over one node, a live route through
//!   groups included, from one snapshot. A key with no live route has `None`.
//! - [`delegations_about`](BigHive::delegations_about): every delegation about a node, live or
//!   not, with its issuer and what it conveys now. One statement per node and a liveness read per
//!   delegation.
//! - [`supplies_into`](BigHive::supplies_into): every delegation *to* a node (the documents
//!   supplied into a role), with the same fields. One statement on the Keyline's
//!   `(audience, subject)` index and a liveness read per delegation. It names only the grants made
//!   to the node itself, not what the node reaches through them.
//! - [`certificates_after`](BigHive::certificates_after): a page of the Keyline's certificate
//!   sequence past a cursor. Every certificate, delegation or revocation, has a durable `seq`, and
//!   commit order is `seq` order, so `seq > cursor` resumes without skipping; nothing is pruned.
//!   An entry is a *hint* that something about its subject changed: a walker rejudges the subject
//!   with the point reads above, it does not apply the entry. Keep the cursor in the same
//!   transaction as the rows it produced, and the walk survives a crash at any point.
//!
//! Every read is of the Keyline as committed: a certificate an ingest has not committed is not
//! seen, and the reads take no lock a writer waits on.
//!
//! The answers are the Keyline store's own types, re-exported here so a caller names them
//! without depending on `keyline_sqlite`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use future_form::Sendable;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::contract::Version;
use keyline::delegation::Delegation;
use keyline::power::Power;
pub use keyline_sqlite::Delegated;
pub use keyline_sqlite::Entry;
pub use keyline_sqlite::Page;
pub use keyline_sqlite::Touched;
use sqlite_rs::SqliteDb;

use super::BigHive;

impl<D: SqliteDb> BigHive<D> {
    /// A counter that moves whenever anything the hive serves may have changed: a certificate or
    /// event ingested, a document's report, an epoch, a peering fact, a lease. A wake-up, not a state:
    /// a caller that keeps a projection of the keyline (cabinet's drawer listing) re-reads it when this
    /// moves, and is woken for more than what it reads, so it reads and sleeps again.
    pub fn moves(&self) -> tokio::sync::watch::Receiver<u64> {
        self.hub.moves()
    }

    /// The power each of `keys` holds over `subject` now, in the order given, through any live
    /// route (groups of groups included), all from one snapshot: `None` for a key with no live
    /// route. `subject` itself stands as Admin over itself.
    pub async fn standing(&self, subject: Identifier, keys: &[Identifier]) -> Vec<Option<Power>> {
        let asks: Vec<(Identifier, Identifier)> = keys.iter().map(|key| (*key, subject)).collect();
        self.standing_over(&asks).await
    }

    /// The power each `(key, subject)` pair holds now, in the order given, through any live route
    /// (groups of groups included), all from one snapshot: `None` for a pair with no live route.
    /// The batched form of [`standing`](Self::standing) for a caller asking one key's standing
    /// over many subjects at once, so a listing answers every entry from a single read.
    pub async fn standing_over(&self, asks: &[(Identifier, Identifier)]) -> Vec<Option<Power>> {
        self.keyline
            .effective_powers(asks)
            .await
            .expect("Keyline answers standing")
    }

    /// Every delegation about each of `subjects`, live or not, with its issuer and the power it
    /// conveys now, keyed by subject, from one snapshot (a subject named twice is answered once).
    pub async fn delegations_about(
        &self,
        subjects: &[Identifier],
    ) -> BTreeMap<Identifier, Vec<Delegated>> {
        let about = self
            .keyline
            .delegations_about(subjects)
            .await
            .expect("Keyline answers its delegations");
        subjects.iter().copied().zip(about).collect()
    }

    /// Every delegation to `audience`, live or not, with its subject, its issuer and the power it
    /// conveys now, from one snapshot: what was supplied into a role, and by whom.
    pub async fn supplies_into(&self, audience: Identifier) -> Vec<Delegated> {
        self.keyline
            .delegations_into(audience)
            .await
            .expect("Keyline answers the delegations into an audience")
    }

    /// Read before preparing a guarded membership batch. A different version
    /// in the writer means that its input snapshot is no longer current.
    pub async fn certificate_version(&self) -> Version {
        Keyline::<Sendable>::version(&self.keyline)
            .await
            .expect("Keyline answers its version")
    }

    /// Signers of empty-retain revocations for the exact pair, including authority-inert ones.
    pub async fn revocation_signers(
        &self,
        subject: Identifier,
        audience: Identifier,
    ) -> BTreeMap<Digest<Delegation>, BTreeSet<Identifier>> {
        self.keyline
            .revocation_signers(subject, audience)
            .await
            .expect("Keyline answers revocation signers")
    }

    /// At most `limit` certificates with a `seq` past `after`, oldest first, and the head of the
    /// sequence in the same snapshot. A walker resumes from
    /// [`Page::through`], not from the last entry: a page shorter
    /// than `limit` covers through the head, past ordinals no certificate took.
    pub async fn certificates_after(&self, after: u64, limit: usize) -> Page {
        self.keyline
            .certificates_after(after, limit)
            .await
            .expect("Keyline pages its certificates")
    }
}

mod annotations;
pub use annotations::AfterMembership;
pub use annotations::Annotation;
pub(crate) use annotations::Annotations;
