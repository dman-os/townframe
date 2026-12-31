//! Keyring and SQLite index entries for unbound target realm proxies (`G''/S''/D''`) and
//! standalone/throwaway invite individuals (ADR 077).

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::invite::InviteNotice;
use big_hive::KeyUnavailable;
use big_hive::PrekeyBundle;
use jiff::Timestamp;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use rand08::RngCore;
use secret_utils_rs::SecretStore;
use sqlite_rs::Database;

use super::Realm;
use super::RealmError;
use super::Realms;
use super::SERVICE;
use super::drawer_of;
use super::hex;
use super::individual_of;
use crate::hive::Hive;
use crate::keyline_drawers::followed::sqlite;

/// An unbound target realm proxy (`G''/S''/D''`) minted for an invite bid before the target drawer
/// id is learned and verified against `invite_commitment`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnboundRealm {
    pub group: GroupKey,
    pub steward: IndividualId,
    pub device: IndividualId,
    pub invite_drawer: DrawerId,
    pub invite_realm: DrawerId,
    pub bid_doc: DocId,
    /// Retained invite replica from which to read submission and collection contacts (ADR 085 §1).
    pub invite_doc: DocId,
    /// The bid realm device that submits the bid to the invite usher.
    pub bid_device: IndividualId,
    /// Expiry of the invite that produced this pending attempt, if any.
    pub expires_at: Option<Timestamp>,
    pub nonce: [u8; 32],
    pub invite_commitment: [u8; 32],
}

/// A bid this node made, as it is kept after the attempt's keys are gone.
#[derive(Debug, Clone, PartialEq)]
pub struct SubmittedBid {
    pub group: GroupKey,
    pub invite_drawer: DrawerId,
    pub submitted_at: Timestamp,
    pub expires_at: Option<Timestamp>,
    pub notice: InviteNotice,
    /// Absent while the attempt is unbound.
    pub outcome: Option<BidOutcome>,
}

/// How an attempt ended on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BidOutcome {
    Joined(DrawerId),
    AlreadyHeld(DrawerId),
    Invalid,
}

impl BidOutcome {
    async fn store(self, db: &impl sqlite_rs::Executor, group: GroupKey) -> Result<(), RealmError> {
        let (outcome, drawer) = match self {
            Self::Joined(drawer) => ("joined", Some(drawer)),
            Self::AlreadyHeld(drawer) => ("alreadyHeld", Some(drawer)),
            Self::Invalid => ("invalid", None),
        };
        sqlite::end_submitted_bid(
            db,
            outcome.into(),
            drawer.map(|drawer| drawer.node().0.to_vec()),
            group.0.to_vec(),
        )
        .await?;
        Ok(())
    }
}

/// A standalone or throwaway individual held by the invite subsystem.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InviteIndividual {
    pub individual: IndividualId,
    pub frozen: bool,
    pub served: bool,
}

/// Where this node keeps the profile it presents as its own person's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::keyline_drawers) struct OwnProfile {
    /// The individual whose key is the person's `did:key`. It signs claims only and has no standing
    /// anywhere, so the drawer's founder can be replaced without changing who the person is.
    pub person: IndividualId,
    pub drawer: DrawerRef,
    pub doc: DocId,
}

fn doc_of(bytes: Vec<u8>) -> DocId {
    DocId::new(<[u8; 32]>::try_from(bytes).expect("a stored doc id is 32 bytes"))
}

pub(super) fn unbound_keyring_name(
    node: &str,
    kind: &str,
    role: &str,
    group: &[u8],
) -> (&'static str, String) {
    let prefix = if kind == "seed" {
        format!("unbound.{role}")
    } else {
        format!("kek.unbound.{role}")
    };
    let mut named = blake3::Hasher::new();
    named.update(node.as_bytes()).update(&[0]).update(group);
    (
        SERVICE,
        format!("{prefix}.{}", hex(named.finalize().as_bytes())),
    )
}

pub(super) fn invite_keyring_name(
    node: &str,
    kind: &str,
    individual: &[u8],
) -> (&'static str, String) {
    let prefix = if kind == "seed" {
        "invite"
    } else {
        "kek.invite"
    };
    let mut named = blake3::Hasher::new();
    named
        .update(node.as_bytes())
        .update(&[0])
        .update(individual);
    (
        SERVICE,
        format!("{prefix}.{}", hex(named.finalize().as_bytes())),
    )
}

fn unbound_of_row(row: sqlite::UnboundRealmRow) -> UnboundRealm {
    UnboundRealm {
        group: GroupKey(row.group_id.try_into().expect("a stored group is 32 bytes")),
        steward: individual_of(&row.steward),
        device: individual_of(&row.device),
        invite_drawer: drawer_of(&row.invite_drawer),
        invite_realm: drawer_of(&row.invite_realm),
        bid_doc: DocId::new(
            <[u8; 32]>::try_from(row.bid_doc).expect("a stored doc id is 32 bytes"),
        ),
        invite_doc: DocId::new(
            <[u8; 32]>::try_from(row.invite_doc).expect("a stored doc id is 32 bytes"),
        ),
        bid_device: individual_of(&row.bid_device),
        expires_at: row.expires_at_ms.map(|ms| {
            Timestamp::from_millisecond(ms).expect("a stored attempt expiry is a valid timestamp")
        }),
        nonce: row.nonce.try_into().expect("a stored nonce is 32 bytes"),
        invite_commitment: row
            .invite_commitment
            .try_into()
            .expect("a stored commitment is 32 bytes"),
    }
}

pub(super) async fn delete_all_invite_entries(
    db: &Database,
    secrets: &SecretStore,
    node: &str,
) -> Result<usize, RealmError> {
    let mut removed = 0;
    for row in sqlite::unbound_realms(db).await? {
        for role in ["steward", "device"] {
            for kind in ["seed", "kek"] {
                let (service, name) = unbound_keyring_name(node, kind, role, &row.group_id);
                removed += usize::from(secrets.delete_secret(service, &name).await?);
            }
        }
        sqlite::delete_unbound_realm(db, row.group_id).await?;
    }
    sqlite::delete_submitted_bids(db).await?;
    // It refers to the individuals.
    sqlite::delete_own_profile(db).await?;
    for row in sqlite::invite_individuals(db).await? {
        for kind in ["seed", "kek"] {
            let (service, name) = invite_keyring_name(node, kind, &row.individual);
            removed += usize::from(secrets.delete_secret(service, &name).await?);
        }
        sqlite::delete_invite_individual(db, row.individual).await?;
    }
    Ok(removed)
}

impl Realms {
    fn unbound_entry(&self, kind: &str, role: &str, group: &[u8]) -> (&'static str, String) {
        unbound_keyring_name(&self.node, kind, role, group)
    }

    fn invite_entry(&self, kind: &str, individual: &[u8]) -> (&'static str, String) {
        invite_keyring_name(&self.node, kind, individual)
    }

    pub(super) async fn invite_entry_of(
        &self,
        id: Vec<u8>,
        kind: &str,
    ) -> Result<(&'static str, String), KeyUnavailable> {
        if let Some(row) = sqlite::unbound_realm_of(&self.db, id.clone())
            .await
            .expect("the unbound realm index reads")
        {
            return Ok(self.unbound_entry(kind, &row.role, &row.group_id));
        }
        if sqlite::invite_individual(&self.db, id.clone())
            .await
            .expect("the invite individual index reads")
            .is_some()
        {
            return Ok(self.invite_entry(kind, &id));
        }
        Err(KeyUnavailable)
    }

    pub(super) async fn register_all_invite_principals(
        &self,
        hive: &Hive,
    ) -> Result<(), RealmError> {
        for unbound in self.unbound_realms().await? {
            for who in [unbound.steward, unbound.device] {
                hive.register_individual(who)
                    .await
                    .map_err(|KeyUnavailable| RealmError::Unavailable)?;
            }
        }
        for item in self.invite_individuals().await? {
            hive.register_individual(item.individual)
                .await
                .map_err(|KeyUnavailable| RealmError::Unavailable)?;
        }
        Ok(())
    }

    /// Record the public ids of an invite or bid drawer's temporary founder for enrollment.
    /// Its keys remain in invite custody, outside the ordinary drawer listing.
    pub(in crate::keyline_drawers) async fn remember_founder(
        &self,
        realm: Realm,
    ) -> Result<(), RealmError> {
        sqlite::put_invite_founder(
            &self.db,
            realm.drawer.node().0.to_vec(),
            realm.group.0.to_vec(),
            Identifier::from(realm.steward).to_bytes().to_vec(),
            Identifier::from(realm.device).to_bytes().to_vec(),
        )
        .await?;
        Ok(())
    }

    /// Look up the temporary founder while both invite individuals are held locally.
    pub(in crate::keyline_drawers) async fn founder(
        &self,
        drawer: DrawerId,
    ) -> Result<Option<Realm>, RealmError> {
        Ok(sqlite::invite_founder(&self.db, drawer.node().0.to_vec())
            .await?
            .map(|row| super::realm_of(&row.drawer, &row.group_id, &row.steward, &row.device)))
    }

    pub(in crate::keyline_drawers) async fn own_profile(
        &self,
    ) -> Result<Option<OwnProfile>, RealmError> {
        Ok(sqlite::own_profile(&self.db).await?.map(|row| OwnProfile {
            person: individual_of(&row.person),
            drawer: DrawerRef {
                drawer: drawer_of(&row.drawer),
                descriptor: doc_of(row.descriptor),
            },
            doc: doc_of(row.doc),
        }))
    }

    /// Remember the profile this node founded. It has one, and its drawer's founder is remembered
    /// already.
    pub(in crate::keyline_drawers) async fn put_own_profile(
        &self,
        profile: &OwnProfile,
    ) -> Result<(), RealmError> {
        let bytes = |doc: &DocId| doc.to_bytes32().expect("a doc id is 32 bytes").to_vec();
        sqlite::put_own_profile(
            &self.db,
            Identifier::from(profile.person).to_bytes().to_vec(),
            profile.drawer.drawer.node().0.to_vec(),
            bytes(&profile.drawer.descriptor),
            bytes(&profile.doc),
        )
        .await?;
        Ok(())
    }

    /// Mint a fresh unbound target realm proxy (`G''/S''/D''`) for an invite bid.
    #[expect(
        clippy::too_many_arguments,
        reason = "an unbound attempt persists its document ids, bid device and verification inputs together"
    )]
    pub async fn mint_unbound(
        &self,
        group: GroupKey,
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
        bid_doc: &DocId,
        invite_doc: &DocId,
        bid_device: IndividualId,
        expires_at: Option<Timestamp>,
        nonce: [u8; 32],
        invite_commitment: [u8; 32],
    ) -> Result<UnboundRealm, RealmError> {
        let mut ids = Vec::with_capacity(2);
        for role in ["steward", "device"] {
            let mut seed = [0u8; 32];
            rand08::rngs::OsRng.fill_bytes(&mut seed);
            let (service, name) = self.unbound_entry("seed", role, &group.0);
            self.secrets.set_secret(service, &name, &seed).await?;
            let (service, name) = self.unbound_entry("kek", role, &group.0);
            self.secrets
                .get_or_create_secret(service, &name, 32)
                .await?;
            ids.push(
                IndividualId::try_from(
                    ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key(),
                )
                .expect("an ed25519 key is a valid individual"),
            );
        }
        let (steward, device) = (ids[0], ids[1]);
        sqlite::put_unbound_realm(
            &self.db,
            group.0.to_vec(),
            Identifier::from(steward).to_bytes().to_vec(),
            Identifier::from(device).to_bytes().to_vec(),
            invite_drawer.node().0.to_vec(),
            invite_realm.node().0.to_vec(),
            bid_doc.to_bytes32().expect("a doc id is 32 bytes").to_vec(),
            invite_doc
                .to_bytes32()
                .expect("a doc id is 32 bytes")
                .to_vec(),
            Identifier::from(bid_device).to_bytes().to_vec(),
            expires_at.map(|ts| ts.as_millisecond()),
            nonce.to_vec(),
            invite_commitment.to_vec(),
        )
        .await?;
        Ok(UnboundRealm {
            group,
            steward,
            device,
            invite_drawer,
            invite_realm,
            bid_doc: bid_doc.clone(),
            invite_doc: invite_doc.clone(),
            bid_device,
            expires_at,
            nonce,
            invite_commitment,
        })
    }

    /// Keep what a person needs to recognise the bid of the unbound proxy `attempt` later.
    pub async fn record_submission(
        &self,
        attempt: &UnboundRealm,
        notice: &InviteNotice,
    ) -> Result<(), RealmError> {
        sqlite::put_submitted_bid(
            &self.db,
            attempt.group.0.to_vec(),
            attempt.invite_drawer.node().0.to_vec(),
            Timestamp::now().as_millisecond(),
            attempt.expires_at.map(|at| at.as_millisecond()),
            serde_json::to_string(notice).expect("a notice serializes"),
        )
        .await?;
        Ok(())
    }

    /// Every bid this node made, newest first.
    pub async fn submitted_bids(&self) -> Result<Vec<SubmittedBid>, RealmError> {
        let at = |ms| Timestamp::from_millisecond(ms).expect("a stored time is valid");
        Ok(sqlite::submitted_bids(&self.db)
            .await?
            .into_iter()
            .map(|row| {
                let drawer = || drawer_of(row.drawer.as_ref().expect("this outcome has a drawer"));
                let outcome = match row.outcome.as_deref() {
                    Some("joined") => Some(BidOutcome::Joined(drawer())),
                    Some("alreadyHeld") => Some(BidOutcome::AlreadyHeld(drawer())),
                    Some("invalid") => Some(BidOutcome::Invalid),
                    Some(other) => unreachable!("the schema has no outcome {other}"),
                    None => None,
                };
                SubmittedBid {
                    group: GroupKey(row.group_id.try_into().expect("a stored group is 32 bytes")),
                    invite_drawer: drawer_of(&row.invite_drawer),
                    submitted_at: at(row.submitted_at_ms),
                    expires_at: row.expires_at_ms.map(at),
                    notice: serde_json::from_str(&row.notice).expect("we wrote the notice"),
                    outcome,
                }
            })
            .collect())
    }

    /// Every unbound target realm proxy awaiting admission verification.
    pub async fn unbound_realms(&self) -> Result<Vec<UnboundRealm>, RealmError> {
        Ok(sqlite::unbound_realms(&self.db)
            .await?
            .into_iter()
            .map(unbound_of_row)
            .collect())
    }

    /// Look up one unbound target realm proxy by `group`.
    pub async fn unbound_realm(&self, group: GroupKey) -> Result<Option<UnboundRealm>, RealmError> {
        Ok(sqlite::unbound_realm(&self.db, group.0.to_vec())
            .await?
            .map(unbound_of_row))
    }

    /// Promote an unbound proxy into a bound drawer realm once commitment verification succeeds.
    ///
    /// Copies the four keyring entries under `drawer` BEFORE committing the SQLite row swap so the
    /// hive embedder never observes a window where neither keyring slot holds the seed or KEK.
    pub async fn bind_unbound(
        &self,
        group: GroupKey,
        drawer: DrawerId,
        descriptor: &DocId,
    ) -> Result<Realm, RealmError> {
        if self.get(drawer).await?.is_some() {
            return Err(RealmError::Held);
        }
        let unbound = self
            .unbound_realm(group)
            .await?
            .ok_or(RealmError::NotUnbound(group))?;
        if unbound.expires_at.is_some_and(|t| t <= Timestamp::now()) {
            return Err(RealmError::Expired);
        }
        for role in ["steward", "device"] {
            for kind in ["seed", "kek"] {
                let (src_svc, src_name) = self.unbound_entry(kind, role, &group.0);
                let bytes = self
                    .secrets
                    .get_secret(src_svc, &src_name)
                    .await?
                    .ok_or(RealmError::Unavailable)?;
                let (dst_svc, dst_name) = self.keyring_entry(kind, role, &drawer.node().0);
                self.secrets.set_secret(dst_svc, &dst_name, &bytes).await?;
            }
        }
        let tx = self.db.begin_write().await?;
        // Keyring IO and waiting for the writer can cross the deadline. Do not
        // promote a stale grant or leave copies under the destination drawer.
        if unbound.expires_at.is_some_and(|t| t <= Timestamp::now()) {
            drop(tx);
            for role in ["steward", "device"] {
                for kind in ["seed", "kek"] {
                    let (svc, name) = self.keyring_entry(kind, role, &drawer.node().0);
                    self.secrets.delete_secret(svc, &name).await?;
                }
            }
            return Err(RealmError::Expired);
        }
        sqlite::put_realm(
            &tx,
            drawer.node().0.to_vec(),
            group.0.to_vec(),
            Identifier::from(unbound.steward).to_bytes().to_vec(),
            Identifier::from(unbound.device).to_bytes().to_vec(),
            descriptor
                .to_bytes32()
                .expect("a descriptor id is 32 bytes")
                .to_vec(),
            false,
            false,
        )
        .await?;
        sqlite::delete_unbound_realm(&tx, group.0.to_vec()).await?;
        BidOutcome::Joined(drawer).store(&tx, group).await?;
        tx.commit().await?;

        for role in ["steward", "device"] {
            for kind in ["seed", "kek"] {
                let (src_svc, src_name) = self.unbound_entry(kind, role, &group.0);
                self.secrets.delete_secret(src_svc, &src_name).await?;
            }
        }
        Ok(Realm {
            drawer,
            group,
            steward: unbound.steward,
            device: unbound.device,
        })
    }

    /// Discard an unbound proxy (for example on commitment mismatch or duplicate admission) and
    /// wipe its keyring entries.
    pub async fn discard_unbound(
        &self,
        group: GroupKey,
        outcome: BidOutcome,
    ) -> Result<Option<UnboundRealm>, RealmError> {
        let existing = self.unbound_realm(group).await?;
        let tx = self.db.begin_write().await?;
        sqlite::delete_unbound_realm(&tx, group.0.to_vec()).await?;
        outcome.store(&tx, group).await?;
        tx.commit().await?;
        for role in ["steward", "device"] {
            for kind in ["seed", "kek"] {
                let (service, name) = self.unbound_entry(kind, role, &group.0);
                self.secrets.delete_secret(service, &name).await?;
            }
        }
        Ok(existing)
    }

    /// Mint a fresh non-frozen invite individual (such as a per-invitee bid realm steward or
    /// device) and register it with `hive`.
    pub async fn mint_invite_individual(
        &self,
        hive: &Hive,
        served: bool,
    ) -> Result<IndividualId, RealmError> {
        let mut seed = [0u8; 32];
        rand08::rngs::OsRng.fill_bytes(&mut seed);
        let who =
            IndividualId::try_from(ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key())
                .expect("an ed25519 key is a valid individual");
        let id_bytes = Identifier::from(who).to_bytes().to_vec();
        let (service, name) = self.invite_entry("seed", &id_bytes);
        self.secrets.set_secret(service, &name, &seed).await?;
        let (service, name) = self.invite_entry("kek", &id_bytes);
        self.secrets
            .get_or_create_secret(service, &name, 32)
            .await?;
        sqlite::put_invite_individual(&self.db, id_bytes, false, served).await?;
        hive.register_individual(who)
            .await
            .map_err(|KeyUnavailable| RealmError::Unavailable)?;
        Ok(who)
    }

    /// Import a [`PrekeyBundle`] as an invite individual (preserving its exact prekey pair and
    /// signed [`KeyOp`](keyhive_core::principal::individual::op::KeyOp)s) and register it with
    /// `hive`. Idempotent across repeated manager imports.
    pub async fn import_invite_individual(
        &self,
        hive: &Hive,
        bundle: &PrekeyBundle,
        frozen: bool,
        served: bool,
    ) -> Result<IndividualId, RealmError> {
        let who = bundle.individual_id();
        let id_bytes = Identifier::from(who).to_bytes().to_vec();
        let existing = sqlite::invite_individual(&self.db, id_bytes.clone()).await?;
        let merged_frozen = frozen || existing.as_ref().is_some_and(|row| row.frozen);
        let merged_served = served || existing.as_ref().is_some_and(|row| row.served);

        let seed = bundle.seed_bytes();
        let (service, name) = self.invite_entry("seed", &id_bytes);
        self.secrets.set_secret(service, &name, &seed).await?;
        let (service, name) = self.invite_entry("kek", &id_bytes);
        self.secrets
            .get_or_create_secret(service, &name, 32)
            .await?;
        sqlite::put_invite_individual(&self.db, id_bytes, merged_frozen, merged_served).await?;
        hive.register_imported_individual(bundle, merged_frozen)
            .await
            .map_err(|KeyUnavailable| RealmError::Unavailable)?;
        Ok(who)
    }

    /// Every invite individual held in this node's index.
    pub async fn invite_individuals(&self) -> Result<Vec<InviteIndividual>, RealmError> {
        Ok(sqlite::invite_individuals(&self.db)
            .await?
            .into_iter()
            .map(|row| InviteIndividual {
                individual: individual_of(&row.individual),
                frozen: row.frozen,
                served: row.served,
            })
            .collect())
    }

    /// Update whether `individual` should be served on the node's endpoint across restarts.
    pub async fn set_invite_individual_served(
        &self,
        individual: IndividualId,
        served: bool,
    ) -> Result<(), RealmError> {
        sqlite::set_invite_individual_served(
            &self.db,
            served,
            Identifier::from(individual).to_bytes().to_vec(),
        )
        .await?;
        Ok(())
    }

    /// Remove an invite individual from the index and delete its keyring entries.
    pub async fn forget_invite_individual(
        &self,
        individual: IndividualId,
    ) -> Result<(), RealmError> {
        let id_bytes = Identifier::from(individual).to_bytes().to_vec();
        sqlite::delete_invite_individual(&self.db, id_bytes.clone()).await?;
        for kind in ["seed", "kek"] {
            let (service, name) = self.invite_entry(kind, &id_bytes);
            self.secrets.delete_secret(service, &name).await?;
        }
        Ok(())
    }
}
