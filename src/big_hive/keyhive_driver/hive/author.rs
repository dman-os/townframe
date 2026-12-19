//! Which of the hive's individuals acts for a document when no caller names one: the one that
//! decrypts it, and the one that writes its checkpoint.
//!
//! A hive's individuals are perfectly connected for a document (see [`super::shared_keys`]), but an
//! individual can open what a remote wrote only through its own leaf of the document's CGKA tree,
//! so the one to ask is a registered individual that **stands** over the document (`Read` or more
//! in the committed Keyline, revocations counted, which [`SqliteKeyline::members_of`] answers for
//! every registered individual in one snapshot) and **holds a leaf** (an `Add` of it in the
//! document's CGKA operations, and no `Remove`). Among those the choice is deterministic: the
//! highest standing, ties broken by the lowest individual id. It is the rule for a checkpoint's
//! author, which no caller names; a decryption takes the same individual, or the best of those that
//! stand when none holds a leaf yet (the content then answers "no key", as it would from any of
//! them).

use std::collections::BTreeSet;

use beekem::operation::CgkaChange;
use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::power::Power;
use sqlite_rs::SqliteDb;

use super::Fail;
use super::Hive;
use super::Ref;
use super::fault;

/// What an individual of the hive may do for a document, for [`Hive::acting`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Acting {
    /// The best individual that stands and holds a leaf: a checkpoint is written by it, or by
    /// no one.
    Author,
    /// [`Author`](Self::Author), else the best that stands, else the lowest registered: a decryption is asked of it.
    Reader,
}

impl<D, S, R> Hive<D, S, R>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    /// The registered individuals that stand over `doc` at `Read` or more, best first.
    async fn standing_over(&self, doc: DocumentId) -> Result<Vec<(IndividualId, Power)>, Fail> {
        let registered: BTreeSet<IndividualId> =
            SqliteKeyhiveStore::<Ref, D>::registered_individuals(&self.db)
                .await
                .map_err(fault)?
                .into_iter()
                .collect();
        let members = self
            .keyline
            .members_of(&[doc.into()])
            .await
            .map_err(fault)?
            .remove(0);
        let mut standing: Vec<(IndividualId, Power)> = members
            .into_iter()
            .filter(|(_, power)| power.is_reader())
            .map(|(member, power)| (IndividualId::from(member), power))
            .filter(|(member, _)| registered.contains(member))
            .collect();
        standing.sort_by_key(|(who, power)| (std::cmp::Reverse(*power), *who));
        Ok(standing)
    }

    /// The individuals holding a leaf of `doc`'s CGKA tree, from its operations (one copy every
    /// individual shares), read through the first of `via` whose key material the embedder can give
    /// now.
    async fn leaves_of(
        &self,
        doc: DocumentId,
        via: &[IndividualId],
    ) -> Result<BTreeSet<IndividualId>, Fail> {
        let mut leaves = BTreeSet::new();
        for who in via {
            // a locked keyring is a condition, not a fault: another may read the same rows
            let Ok(keks) = self.individuals.keks(*who).await else {
                continue;
            };
            let store = SqliteKeyhiveStore::<Ref, D>::new(self.db.clone(), *who, keks);
            let reader = self.db.begin_read().await.map_err(fault)?;
            let ops = store.session(&reader).load_cgka_ops(doc).await;
            D::end_read(reader).await.map_err(fault)?;
            for op in ops.map_err(fault)? {
                match &op.payload().change {
                    CgkaChange::Add { added_id, .. } => {
                        leaves.insert(IndividualId::from(*added_id));
                    }
                    // a remove that names no member (it leaves them to the citations) removes none
                    // here: such an individual no longer stands, and standing is checked first
                    CgkaChange::Remove { removed, .. } => {
                        for member in removed {
                            leaves.remove(&IndividualId::from(member.id));
                        }
                    }
                    CgkaChange::Update { .. } => {}
                }
            }
            break;
        }
        Ok(leaves)
    }

    /// The individual that acts for `doc` ([`Acting`]), or `None` if none stands over it (or, for
    /// [`Acting::Author`], none of them holds a leaf).
    pub(crate) async fn acting(
        &self,
        doc: DocumentId,
        acting: Acting,
    ) -> Result<Option<IndividualId>, Fail> {
        let standing = self.standing_over(doc).await?;
        if standing.is_empty() {
            // Nobody stands now. A decryption is still asked of one individual (the lowest id of
            // the hive's), whose keyhive decides what a revoked member keeps opening (what it
            // held before the revocation, by its watermark); no checkpoint is written by no one.
            return Ok(match acting {
                Acting::Author => None,
                Acting::Reader => SqliteKeyhiveStore::<Ref, D>::registered_individuals(&self.db)
                    .await
                    .map_err(fault)?
                    .into_iter()
                    .min(),
            });
        }
        let candidates: Vec<IndividualId> = standing.iter().map(|(who, _)| *who).collect();
        let leaves = self.leaves_of(doc, &candidates).await?;
        let author = candidates.iter().find(|who| leaves.contains(*who)).copied();
        Ok(match acting {
            Acting::Author => author,
            Acting::Reader => author.or_else(|| candidates.first().copied()),
        })
    }

    /// Whether `who` stands over `doc` at `Read` or more now: what an ephemeral key read for it
    /// requires.
    pub(crate) async fn stands(&self, doc: DocumentId, who: IndividualId) -> Result<bool, Fail> {
        let power = keyline::contract::Keyline::<Sendable>::effective_power(
            &self.keyline,
            doc.into(),
            who.into(),
        )
        .await
        .map_err(fault)?
        .value;
        Ok(power.is_some_and(Power::is_reader))
    }
}
