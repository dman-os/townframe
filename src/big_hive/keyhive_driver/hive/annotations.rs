//! The final step of a membership batch. Its reads and the instance receiving its certificates
//! share the writer transaction with the ordinary steps.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use future_form::Sendable;
use futures::future::BoxFuture;
use keyhive_codec::traits::Encode;
use keyhive_core::certificate::decode_stored;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_crypto::verified::Verified;
use keyline::certificate::Certificate;
use keyline::certificate::CertificateId;
use keyline::contract::Keyline;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline::revocation::Revocation;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::SqliteDb;

use super::Fail;
use super::Hive;
use super::Inst;
use super::Operation;
use super::Ref;
use super::fault;
use crate::certificates::AfterMembership;
use crate::certificates::Annotation;
use crate::certificates::Annotations;

struct View<'a, D: SqliteDb>(&'a SqliteKeyline<ContentHeads<Ref>, D>);

impl<D: SqliteDb> AfterMembership for View<'_, D> {
    fn standing<'a>(
        &'a self,
        subject: Identifier,
        keys: &'a [Identifier],
    ) -> BoxFuture<'a, Vec<Option<Power>>> {
        Box::pin(async move {
            let asks: Vec<_> = keys.iter().map(|key| (*key, subject)).collect();
            self.0
                .effective_powers(&asks)
                .await
                .expect("Keyline answers standing")
        })
    }

    fn conveys<'a>(&'a self, id: Digest<Delegation>) -> BoxFuture<'a, Option<Power>> {
        Box::pin(async move {
            Keyline::<Sendable>::conveyed_power(self.0, id)
                .await
                .expect("Keyline answers conveyed power")
                .value
        })
    }
}

/// A repeat is idempotent until someone reverses it. As in Keyhive's private `unrevoked`,
/// follow an existing chain of reissues before choosing a new citation: when several revocations
/// name the same delegation, picking the first unconditionally could fork that chain.
async fn unrevoked<D: SqliteDb>(
    keyline: &SqliteKeyline<ContentHeads<Ref>, D>,
    issuer: Identifier,
    mut relay: Delegation,
) -> Result<Delegation, Fail> {
    let mut held = None;
    loop {
        let id = Digest::of(&issuer, &relay.encode());
        let revocations = Keyline::<Sendable>::revocations_of(keyline, id)
            .await
            .map_err(fault)?
            .value;
        let Some(first) = revocations.first() else {
            return Ok(relay);
        };
        if revocations.len() == 1 {
            relay = relay.reissue(*first);
            continue;
        }
        let held = match &held {
            Some(held) => held,
            None => held.insert(
                Keyline::<Sendable>::delegations_to(keyline, relay.subject, relay.audience)
                    .await
                    .map_err(fault)?
                    .value,
            ),
        };
        relay = revocations
            .iter()
            .map(|revocation| relay.reissue(*revocation))
            .find(|next| held.contains_key(&Digest::of(&issuer, &next.encode())))
            .unwrap_or_else(|| relay.reissue(*first));
    }
}

/// Only a decision checked against the version before the ordinary steps can run after them.
pub(super) struct Guarded {
    annotations: Annotations,
    at: usize,
}

pub(super) fn guard(
    annotations: Option<Annotations>,
    op: &Operation,
    before: keyline::contract::Version,
) -> Result<Option<Guarded>, Fail> {
    let Some(annotations) = annotations else {
        return Ok(None);
    };
    let Operation::Batch { batch, .. } = op else {
        unreachable!("only a membership batch carries annotations")
    };
    let at = batch.steps.len();
    if annotations.version != before {
        return Err(Fail::Membership(at));
    }
    Ok(Some(Guarded { annotations, at }))
}

impl Guarded {
    pub(super) async fn apply<D, S, R>(
        self,
        hive: &Hive<D, S, R>,
        inst: &Inst<D, S, R>,
        issuer: Identifier,
        affected: &mut BTreeSet<DocumentId>,
        standing_before: &mut BTreeMap<DocumentId, BTreeMap<Identifier, Power>>,
    ) -> Result<(), Fail>
    where
        D: SqliteDb,
        S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
        R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
    {
        let (subjects, certificates) = sign(
            &hive.routed_keyline,
            &inst.signer,
            issuer,
            self.annotations,
            self.at,
        )
        .await?;
        // Relay changes ciphertext access. Only now do we know the additional subjects;
        // any standing the ordinary steps could change was already captured before them.
        let extra = hive.affected(subjects).await?;
        standing_before.extend(hive.standing(extra.difference(affected).copied()).await?);
        affected.extend(extra);
        for certificate in certificates {
            // Use Keyhive's insert lock, citation cache and listener just like an ingest.
            inst.keyhive
                .receive_certificate(certificate)
                .await
                .map_err(fault)?;
        }
        Ok(())
    }
}

/// Resolve every target against the same post-step view, before inserting any annotations.
async fn sign<D: SqliteDb, S: AsyncSigner<Sendable>>(
    keyline: &SqliteKeyline<ContentHeads<Ref>, D>,
    signer: &S,
    issuer: Identifier,
    annotations: Annotations,
    at: usize,
) -> Result<(BTreeSet<Identifier>, Vec<Certificate<ContentHeads<Ref>>>), Fail> {
    let decisions = (annotations.decide)(&View(keyline))
        .await
        .ok_or(Fail::Membership(at))?;
    let mut subjects = BTreeSet::new();
    let mut certificates = Vec::with_capacity(decisions.len());
    for decision in decisions {
        certificates.push(match decision {
            Annotation::Relay { subject, audience } => {
                subjects.insert(subject);
                let relay = unrevoked(
                    keyline,
                    issuer,
                    Delegation::new(audience, subject, Power::Relay),
                )
                .await?;
                let signed = Verified::sign::<Sendable, S>(&relay, signer)
                    .await
                    .map_err(|_| Fail::Keys)?;
                Certificate::Delegation(Arc::clone(signed.signed()))
            }
            Annotation::Reverse { target } => {
                let held = Keyline::<Sendable>::get(keyline, CertificateId::Delegation(target))
                    .await
                    .map_err(fault)?
                    .value;
                let Some(Certificate::Delegation(signed)) = held else {
                    return Err(Fail::Membership(at));
                };
                let (by, delegation): (Identifier, Delegation) =
                    decode_stored::<_, std::convert::Infallible>(&signed)
                        .expect("the set holds delegations it can decode");
                if delegation.power != Power::Relay || by == delegation.subject {
                    return Err(Fail::Membership(at));
                }
                subjects.insert(delegation.subject);
                let signed = Verified::sign::<Sendable, S>(&Revocation::new(target), signer)
                    .await
                    .map_err(|_| Fail::Keys)?;
                Certificate::Revocation(Arc::clone(signed.signed()))
            }
        });
    }
    Ok((subjects, certificates))
}
