//! Who is in a drawer, and in what role (ADR 073 sections 4, 6 and 8): adding and removing people,
//! changing levels, including other drawers, and rotating the admin classes when an Admin leaves.
//!
//! Every operation is one `big_hive` plan with one membership batch, signed by one individual
//! (`by`), so it lands whole or not at all. The graph is the only store of who holds what; this
//! layer reads the descriptor to learn which node plays which role, asks Keyline whether `by` has
//! the standing the operation needs, and writes the certificates.
//!
//! # Who may do what
//!
//! - **Add or remove a member or curator**: a member manager (an Admin of the role, which owners
//!   reach through nesting). Keyline would also accept a plain member inviting at or below their
//!   own level, riding their own standing; that grant dies with its issuer, so it is **provisional**
//!   and only [`OpenDrawer::invite_provisionally`] makes one. The decided default is that only
//!   member managers add people.
//! - **Add a member manager**: an Admin of MemberManagers (a manager or an owner).
//! - **Remove a member manager or a curator-admin**: costs a rotation ([`OpenDrawer::rotate`]), because
//!   whoever ever held Admin over a role keeps deny-only revocation power over it forever. An
//!   owner does it, as one batch.
//! - **Include another drawer**: anyone with standing of at least the level in the child; the
//!   inclusion rides their standing. A drawer that wants its managers to cut inclusions, or
//!   inclusions that outlive the includer, routes them through a Links role.
//!
//! # One plan per operation, including the descriptor
//!
//! The descriptor names role nodes by key. A rotation, a new Links role and a first Shared or
//! Delisted node found groups, so they found them under reserved identities
//! ([`Hive::reserve_group`]): the new descriptor is known before the plan runs, and its rewrite is an
//! entry of the same plan as the nodes and memberships, all or nothing.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;

use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::InventoryEntry;
use big_cabinet_core::drawer::node::RoleEntry;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::views::MemberLevel as Level;
use big_hive::MembershipBatch;
use big_hive::OpenOptions;
use big_hive::Plan;
use big_hive::Principal;
use big_hive::Reach;
use big_hive::Roots;
use big_hive::coordinator::PlanError;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::descriptor_doc;
use super::found::key;
use super::realm::Realm;
use crate::hive::Founding;
use crate::hive::Hive;

fn power_of(level: Level) -> Power {
    match level {
        Level::Read => Power::Read,
        Level::Edit => Power::Edit,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DrawerError {
    /// The hive does not hold the descriptor doc, or holds it with no descriptor in it yet (its
    /// content has not been delivered).
    #[error("the hive does not hold the descriptor doc")]
    Absent,
    /// The hive holds the descriptor doc but the acting realm cannot read it: it has not been
    /// admitted yet, or no longer reads the drawer's metadata.
    #[error("the acting realm cannot read the descriptor")]
    Unreadable,
    #[error("the descriptor is missing or does not name this drawer")]
    NotADescriptor,
    #[error("the descriptor cannot be read or written: {0}")]
    Descriptor(String),
    #[error("the drawer has no {0:?} role")]
    NoRole(RoleKind),
    #[error(
        "cannot rotate drawer authority with unknown role {0:?}; upgrade and reopen the drawer"
    )]
    UnknownRotationRole(String),
    /// The acting individual lacks the standing the operation needs: an Admin of `needs`.
    #[error("the acting individual does not administer {needs:?}")]
    Denied { needs: RoleKind },
    #[error("the plan was not committed: {0:?}")]
    Plan(PlanError<Infallible, Infallible>),
    #[error("the drawer already has an inventory named `{0}`")]
    InventoryExists(String),
    #[error(transparent)]
    Invite(#[from] super::invites::InviteHostError),
    #[error("the hive is draining")]
    Draining,
}

impl From<PlanError<Infallible, Infallible>> for DrawerError {
    fn from(error: PlanError<Infallible, Infallible>) -> Self {
        Self::Plan(error)
    }
}

/// A drawer, opened by an individual of the hive: its descriptor, read and checked, and the
/// operations that change who is in it.
pub struct OpenDrawer {
    hive: Arc<Hive>,
    /// The realm this node acts through in the drawer: its steward signs admin acts, its device
    /// the rest (ADR 073 section 7).
    acting: Realm,
    reference: DrawerRef,
    descriptor: DrawerDescriptor,
    // Rewrites must not overwrite roles that arrived after this descriptor was read.
    descriptor_heads: Vec<automerge::ChangeHash>,
}

fn identifier(node: GroupKey) -> Identifier {
    Identifier::from_bytes(node.0).expect("a descriptor names keys of nodes it found")
}

fn group(node: GroupKey) -> GroupId {
    GroupId::from(identifier(node))
}

impl OpenDrawer {
    /// Open the drawer `reference` names as `by`: read its descriptor doc and accept it only if it
    /// names the drawer it was found for. A reference whose descriptor names another drawer is
    /// somebody else's.
    pub async fn open(
        hive: &Arc<Hive>,
        acting: Realm,
        reference: DrawerRef,
    ) -> Result<Self, DrawerError> {
        let document = crate::hive::document_id(&reference.descriptor)
            .map_err(|_| DrawerError::NotADescriptor)?;
        // Check directory presence, standing, and stored content before `get_doc` (which binds the
        // handle immediately): while only keyhive admission events have arrived (`tree_rev == 0`),
        // opening and dropping a `BigDocHandle` starts/opens the Document machine for a guaranteed
        // `Absent` read.
        let Some(head_state) = hive.doc_head_state(&document).await else {
            return Err(DrawerError::Absent);
        };
        // A read is of no individual (the hive has one machine per document, readable when any
        // individual of it reads), so who may open the drawer is asked of the graph: the realm that
        // opens it must itself stand over the descriptor, or it is not a reader of the drawer
        // (a removed manager can no longer open it).
        if hive
            .standing(
                Identifier::from(document),
                &[Identifier::from(acting.steward)],
            )
            .await[0]
            .is_none()
        {
            return Err(DrawerError::Unreadable);
        }
        if head_state.tree_rev == 0 {
            return Err(DrawerError::Absent);
        }
        let handle = hive
            .get_doc(&document, OpenOptions::default())
            .await
            .map_err(|_| DrawerError::Draining)?;
        let (descriptor, descriptor_heads) = handle
            .read(|doc| Ok((descriptor_doc::read(doc)?, doc.get_heads())))
            .await
            .map_err(|rejected| match rejected {
                big_hive::document::Rejected::Unreadable => DrawerError::Unreadable,
                other => DrawerError::Descriptor(format!("{other:?}")),
            })?
            .map_err(DrawerError::Descriptor)?;
        if descriptor.is_none() {
            tracing::info!(target: "instr", ?document, "INSTR drawer descriptor doc is held with no descriptor in it"); // INSTR
        }
        // A held doc that carries no descriptor datum is one whose content has not been delivered
        // yet (a fresh hydration), the same as not holding it: the open is retried when it moves.
        let descriptor = descriptor.ok_or(DrawerError::Absent)?;
        if descriptor.drawer_id() != reference.drawer {
            return Err(DrawerError::NotADescriptor);
        }
        Ok(Self {
            hive: Arc::clone(hive),
            acting,
            reference,
            descriptor,
            descriptor_heads,
        })
    }

    pub fn descriptor(&self) -> &DrawerDescriptor {
        &self.descriptor
    }

    pub fn reference(&self) -> &DrawerRef {
        &self.reference
    }

    pub fn acting(&self) -> &Realm {
        &self.acting
    }

    pub fn hive(&self) -> &Arc<Hive> {
        &self.hive
    }

    pub fn manager_meta_doc(&self) -> &big_cabinet_core::DocId {
        &self.descriptor.manager_meta
    }

    pub fn role_node(&self, role: RoleKind) -> Result<GroupKey, DrawerError> {
        self.role(role)
    }

    /// Require that `acting` administers `MemberManagers` (i.e. is a member manager or owner).
    pub async fn require_manager(&self) -> Result<GroupKey, DrawerError> {
        self.administered(RoleKind::MemberManagers).await
    }

    fn role(&self, role: RoleKind) -> Result<GroupKey, DrawerError> {
        self.descriptor.role(&role).ok_or(DrawerError::NoRole(role))
    }

    /// The role's node, if `by` holds Admin over it.
    pub(super) async fn administered(&self, role: RoleKind) -> Result<GroupKey, DrawerError> {
        let node = self.role(role.clone())?;
        let power = self
            .hive
            .agent_access_on(Identifier::from(self.acting.steward), identifier(node))
            .await;
        if power >= Some(Power::Admin) {
            Ok(node)
        } else {
            Err(DrawerError::Denied { needs: role })
        }
    }

    /// Commit `batch` signed by `signer`: the steward for an admin act, the device otherwise.
    pub(super) async fn commit(
        &self,
        signer: IndividualId,
        batch: MembershipBatch,
    ) -> Result<big_hive::PlanOutputs, DrawerError> {
        let mut plan = Plan::<_, Infallible>::new(&self.hive);
        plan.memberships(signer, batch);
        Ok(self.hive.write_docs(plan).await?)
    }

    /// A descriptor-only edit is a normal device write. Only a change of roles
    /// needs the steward's exclusive membership batch; then the new nodes and
    /// the descriptor naming them must land together or not at all.
    pub(super) async fn commit_rewriting(
        &mut self,
        batch: Option<MembershipBatch>,
        next: DrawerDescriptor,
    ) -> Result<(), DrawerError> {
        let document: DocumentId = crate::hive::document_id(&self.reference.descriptor)
            .map_err(|_| DrawerError::NotADescriptor)?;
        let handle = self
            .hive
            .get_doc(&document, OpenOptions::default())
            .await
            .map_err(|_| DrawerError::Draining)?;
        let written = next.clone();
        let mut plan = Plan::<_, Infallible>::new(&self.hive);
        let slot = plan.edit(
            &handle,
            if batch.is_some() {
                self.acting.steward
            } else {
                self.acting.device
            },
            big_hive::DocEdit::<(), Infallible>::new(move |tx| {
                // the descriptor is this crate's own datum: failing to write it is a bug
                descriptor_doc::write(tx, &written).expect("a descriptor is a writable datum");
                Ok(())
            })
            // A stale descriptor can miss roles that arrived after it was read.
            .if_heads(self.descriptor_heads.clone()),
        );
        if let Some(batch) = batch {
            plan.memberships(self.acting.steward, batch);
        }
        let outputs = self.hive.write_docs(plan).await?;
        self.descriptor_heads = outputs.heads(&slot).to_vec();
        self.descriptor = next;
        Ok(())
    }

    /// Prepare an Admin grant for a plan that also writes a document as this realm's steward.
    pub(super) async fn prepare_grant(
        &self,
        who: Identifier,
        role: RoleKind,
        power: Power,
    ) -> Result<MembershipBatch, DrawerError> {
        let node = self.administered(role).await?;
        let mut batch = MembershipBatch::new();
        batch.add(who, group(node), power);
        Ok(batch)
    }

    /// Add `who` to Members at `level`. Needs Admin over Members: a member manager or an owner.
    pub async fn add_member(&self, who: Identifier, level: Level) -> Result<(), DrawerError> {
        let batch = self
            .prepare_grant(who, RoleKind::Members, power_of(level))
            .await?;
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Add `who` to Curators (an Edit membership of a transit role).
    pub async fn add_curator(&self, who: Identifier) -> Result<(), DrawerError> {
        let batch = self
            .prepare_grant(who, RoleKind::Curators, Power::Edit)
            .await?;
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Add `who` to MemberManagers as an Admin member. Needs Admin over MemberManagers.
    pub async fn add_member_manager(&self, who: Identifier) -> Result<(), DrawerError> {
        let batch = self
            .prepare_grant(who, RoleKind::MemberManagers, Power::Admin)
            .await?;
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Direct profile documents minted for admissions of `who` that must be retired with a role
    /// grant (ADR 086 §3, ADR 085 §7).
    async fn admitted_profiles(&self, who: Identifier) -> Result<Vec<DocumentId>, DrawerError> {
        let profiles =
            super::invites::admitted_profile_docs(&self.hive, self.manager_meta_doc(), who).await?;
        Ok(profiles
            .into_iter()
            .map(|profile| {
                let identifier = Identifier::from_bytes(
                    profile
                        .to_bytes32()
                        .expect("a stored profile doc id is 32 bytes"),
                )
                .expect("a stored profile doc id is a valid key");
                DocumentId::from(identifier)
            })
            .collect())
    }

    /// Remove `who` from Members. One certificate. `retain_others` keeps what `who` themselves
    /// admitted alive under the remover's signature (survivors are not collateral).
    pub async fn remove_member(&self, who: Identifier) -> Result<(), DrawerError> {
        let members = self.administered(RoleKind::Members).await?;
        let profiles = self.admitted_profiles(who).await?;
        let mut batch = MembershipBatch::new();
        batch.revoke(who, group(members), true);
        for profile in profiles {
            batch.revoke(who, profile, false);
        }
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Remove a curator seat, preserving observed decisions that would otherwise lapse
    /// on documents the drawer can still list independently of that seat.
    pub async fn remove_curator(&self, who: Identifier) -> Result<(), DrawerError> {
        let version = self.hive.certificate_version().await;
        let curators = self.administered(RoleKind::Curators).await?;
        self.active_curators().await?;
        let profiles = self.admitted_profiles(who).await?;
        let mut batch = MembershipBatch::new();
        batch.revoke(who, group(curators), true);
        for profile in profiles {
            batch.revoke(who, profile, false);
        }
        self.carry_forward(&mut batch, version, curators).await?;
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Add `who` to Relays: it is served the drawer's ciphertext and metadata but cannot read the
    /// content. A relay joins its role at Read, since the role's own supply caps the content at
    /// Relay and a Relay-level membership would cap the metadata at Relay too. Needs Admin over
    /// Relays: an owner.
    pub async fn add_relay(&self, who: Identifier) -> Result<(), DrawerError> {
        let relays = self.administered(RoleKind::Relays).await?;
        let mut batch = MembershipBatch::new();
        batch.add(who, group(relays), Power::Read);
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Remove `who` from Relays.
    pub async fn remove_relay(&self, who: Identifier) -> Result<(), DrawerError> {
        let relays = self.administered(RoleKind::Relays).await?;
        let mut batch = MembershipBatch::new();
        batch.revoke(who, group(relays), true);
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Change `who`'s level in Members: the old membership is revoked (keeping what they admitted)
    /// and the new one granted, in one batch.
    pub async fn set_level(&self, who: Identifier, level: Level) -> Result<(), DrawerError> {
        let members = self.administered(RoleKind::Members).await?;
        let mut batch = MembershipBatch::new();
        batch
            .revoke(who, group(members), true)
            .add(who, group(members), power_of(level));
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// A plain member invites `who` at or below their own level, riding their own standing: Keyline
    /// accepts it, and it dies with the inviter. A level above the inviter's own is refused.
    pub async fn invite_provisionally(
        &self,
        who: Identifier,
        level: Level,
    ) -> Result<(), DrawerError> {
        let members = self.role(RoleKind::Members)?;
        let own = self
            .hive
            .agent_access_on(Identifier::from(self.acting.device), identifier(members))
            .await;
        if own < Some(power_of(level)) {
            return Err(DrawerError::Denied {
                needs: RoleKind::Members,
            });
        }
        let mut batch = MembershipBatch::new();
        batch.add(who, group(members), power_of(level));
        self.commit(self.acting.device, batch).await.map(drop)
    }

    /// Include the drawer `parent` in this one at `level`, riding `by`'s own standing in this
    /// drawer (no admission step: Keyline refuses a level `by` does not hold). Parent members
    /// reach this drawer's docs at the lower of their level and `level`. With `through_links` the
    /// inclusion is a member of the Links role instead, which the drawer's managers can cut.
    pub async fn include(
        &self,
        parent: DrawerId,
        level: Level,
        through_links: bool,
    ) -> Result<(), DrawerError> {
        let target = if through_links {
            self.role(RoleKind::Links)?
        } else {
            self.reference.drawer.node()
        };
        let mut batch = MembershipBatch::new();
        batch.add(identifier(parent.node()), group(target), power_of(level));
        self.commit(self.acting.device, batch).await.map(drop)
    }

    /// Cut an inclusion `by` made, or, for one made through Links, any manager's.
    pub async fn cut(&self, parent: DrawerId, through_links: bool) -> Result<(), DrawerError> {
        let target = if through_links {
            self.role(RoleKind::Links)?
        } else {
            self.reference.drawer.node()
        };
        let mut batch = MembershipBatch::new();
        batch.revoke(identifier(parent.node()), group(target), false);
        self.commit(self.acting.device, batch).await.map(drop)
    }

    /// Mint the Links role: an Edit member of the Drawer node (transit, so rotating a parent's
    /// managers never rotates this drawer) administered by MemberManagers, who admit parents into
    /// it and cut them alone. Needs Admin over MemberManagers and over the Drawer node's owners.
    /// One plan: the role, its membership and the descriptor's rewrite.
    pub async fn add_links_role(&mut self) -> Result<(), DrawerError> {
        let managers = self.administered(RoleKind::MemberManagers).await?;
        let reserved = self.hive.reserve_group();
        let mut batch = MembershipBatch::new();
        let links = batch.found_group(
            Roots::Explicit(vec![(Principal::Id(identifier(managers)), Power::Admin)]),
            Some(&reserved),
        );
        batch.add(links, group(self.reference.drawer.node()), Power::Edit);
        let mut next = self.descriptor.clone();
        next.roles.push(RoleEntry {
            role: RoleKind::Links,
            node: key(reserved.id()),
            extra: Default::default(),
        });
        self.commit_rewriting(Some(batch), next).await
    }

    /// Add a named blob inventory: a doc rooted in the Meta node (like the descriptor, so the roles
    /// that read metadata read it) and the descriptor's rewrite naming it, as one plan. Needs Admin
    /// over Owners, since only an owner may write the descriptor. Answers the inventory's doc.
    pub async fn add_inventory(
        &mut self,
        name: &str,
    ) -> Result<big_cabinet_core::DocId, DrawerError> {
        if self.descriptor.inventory(name).is_some() {
            return Err(DrawerError::InventoryExists(name.to_owned()));
        }
        let owners = self.administered(RoleKind::Owners).await?;
        let meta = self.role(RoleKind::Meta)?;
        let reserved = self.hive.reserve_doc();
        let inventory = crate::hive::doc_id(reserved.id());
        let mut next = self.descriptor.clone();
        next.inventories.push(InventoryEntry {
            name: name.to_owned(),
            doc: inventory.clone(),
            extra: Default::default(),
        });
        let document: DocumentId = crate::hive::document_id(&self.reference.descriptor)
            .map_err(|_| DrawerError::NotADescriptor)?;
        let handle = self
            .hive
            .get_doc(&document, OpenOptions::default())
            .await
            .map_err(|_| DrawerError::Draining)?;
        let written = next.clone();
        let mut plan = Plan::<_, Infallible>::new(&self.hive);
        let slot = plan.edit(
            &handle,
            self.acting.steward,
            big_hive::DocEdit::<(), Infallible>::new(move |tx| {
                descriptor_doc::write(tx, &written).expect("a descriptor is a writable datum");
                Ok(())
            })
            .if_heads(self.descriptor_heads.clone()),
        );
        plan.found(
            self.acting.steward,
            Founding::new()
                .rooted(vec![
                    (Principal::Id(identifier(meta)), Power::Edit),
                    (Principal::Id(identifier(owners)), Power::Edit),
                ])
                .reserved(&reserved)
                .into_new_doc(),
        )
        .expect("a seeded doc is storable");
        let outputs = self.hive.write_docs(plan).await?;
        self.descriptor_heads = outputs.heads(&slot).to_vec();
        self.descriptor = next;
        Ok(inventory)
    }

    /// A curator's attestation lists an owned root only, never a shared doc.
    /// Relay can convey ciphertext but cannot keep a plaintext route alive.
    pub(crate) async fn attest(&self, doc: DocumentId) -> Result<(), DrawerError> {
        let mut batch = MembershipBatch::new();
        batch.add(identifier(self.reference.drawer.node()), doc, Power::Relay);
        self.commit(self.acting.device, batch).await.map(drop)
    }

    /// A native Edit supply rides `by`'s own standing. Even a non-curator can
    /// grant access this way, but only a current curator's supply can list a doc.
    #[cfg(test)]
    pub(super) async fn supply(
        &self,
        doc: DocumentId,
        by: IndividualId,
    ) -> Result<(), DrawerError> {
        self.supply_at(doc, by, Level::Edit).await
    }

    #[cfg(test)]
    pub(super) async fn supply_at(
        &self,
        doc: DocumentId,
        by: IndividualId,
        level: Level,
    ) -> Result<(), DrawerError> {
        let shared = self.role(RoleKind::Shared)?;
        let mut batch = MembershipBatch::new();
        batch.add(identifier(shared), doc, power_of(level));
        self.commit(by, batch).await.map(drop)
    }

    // A retired Curators node still has members. Rotation cuts its Edit supply
    // to the drawer; a handle opened before that cut must not use the old seats.
    async fn active_curators(&self) -> Result<Identifier, DrawerError> {
        let curators = identifier(self.role(RoleKind::Curators)?);
        let drawer = identifier(self.reference.drawer.node());
        if self.hive.standing(drawer, &[curators]).await[0] < Some(Power::Edit) {
            return Err(DrawerError::Denied {
                needs: RoleKind::Curators,
            });
        }
        Ok(curators)
    }

    /// Whether the target device currently stands in the active generation.
    pub async fn is_curator(&self) -> Result<bool, DrawerError> {
        let curators = self.active_curators().await?;
        Ok(self
            .hive
            .standing(curators, &[self.acting.device.into()])
            .await[0]
            .is_some_and(Power::is_editor))
    }

    /// A curator hides a doc without granting plaintext access via Delisted (a role
    /// the Drawer node itself reaches at Read) or cutting any existing access.
    pub async fn delist(&self, doc: DocumentId) -> Result<(), DrawerError> {
        let version = self.hive.certificate_version().await;
        let curators = self.active_curators().await?;
        let signer = self.acting.steward;
        if !self.hive.standing(curators, &[signer.into()]).await[0].is_some_and(Power::is_editor) {
            return Err(DrawerError::Denied {
                needs: RoleKind::Curators,
            });
        }
        let hide = big_hive::certificates::Annotation::Relay {
            subject: doc.into(),
            audience: identifier(self.role(RoleKind::Delisted)?),
        };
        let mut batch = MembershipBatch::new();
        batch.annotate_at(version, move |_| Box::pin(async move { Some(vec![hide]) }));
        self.commit(signer, batch).await.map(drop)
    }

    /// The direct memberships of `role`'s node, by member and level.
    async fn roster(&self, role: GroupKey) -> BTreeMap<Identifier, Power> {
        let node = identifier(role);
        self.hive
            .members_of(&[node], Reach::Direct)
            .await
            .remove(&node)
            .unwrap_or_default()
    }

    /// Remove `removed`, an Admin member of MemberManagers, and rotate: a fresh generation of
    /// MemberManagers, Members and Curators, re-admitting everyone who stays, in one plan signed by
    /// `by`, an owner. An ex-Admin keeps deny-only revocation power over what they
    /// administered forever, so the roles are replaced rather than edited, and nothing they can
    /// still revoke is live afterwards. Documents are untouched: they are rooted and supplied at
    /// Edit, so no doc's root edge or supply moves.
    ///
    /// Memberships are re-issued without `retain_others`: re-admission is the point, and the old
    /// generation is retired from the Drawer node and Meta in the same batch. The new nodes are
    /// founded under reserved identities, so the descriptor's rewrite is an entry of the same plan.
    /// Rotation is refused if this build does not understand every role: an unhandled role may
    /// need its grants rewired to cut off the old generation or preserve the survivors' access.
    pub async fn rotate(&mut self, removed: Identifier) -> Result<(), DrawerError> {
        let version = self.hive.certificate_version().await;
        let owners = self.administered(RoleKind::Owners).await?;
        // Keep this exhaustive so adding a role requires deciding how rotation handles it.
        for entry in &self.descriptor.roles {
            match &entry.role {
                RoleKind::Unknown(role) => {
                    return Err(DrawerError::UnknownRotationRole(role.clone()));
                }
                RoleKind::Owners
                | RoleKind::MemberManagers
                | RoleKind::Members
                | RoleKind::Curators
                | RoleKind::Relays
                | RoleKind::Shared
                | RoleKind::Meta
                | RoleKind::ManagerMeta
                | RoleKind::Sensitive
                | RoleKind::Links
                | RoleKind::Delisted => {}
            }
        }
        let (old_managers, old_members, old_curators, meta, manager_meta) = (
            self.role(RoleKind::MemberManagers)?,
            self.role(RoleKind::Members)?,
            self.role(RoleKind::Curators)?,
            self.role(RoleKind::Meta)?,
            self.role(RoleKind::ManagerMeta)?,
        );
        let drawer = group(self.reference.drawer.node());
        let (managers, members, curators) = futures::join!(
            self.roster(old_managers),
            self.roster(old_members),
            self.roster(old_curators)
        );

        let [reserved_managers, reserved_members, reserved_curators] =
            std::array::from_fn(|_| self.hive.reserve_group());
        let mut batch = MembershipBatch::new();
        let new_managers = batch.found_group(
            Roots::Explicit(vec![(Principal::Id(identifier(owners)), Power::Admin)]),
            Some(&reserved_managers),
        );
        let admins = |who| Roots::Explicit(vec![(Principal::Founded(who), Power::Admin)]);
        let new_members = batch.found_group(admins(new_managers), Some(&reserved_members));
        let new_curators = batch.found_group(admins(new_managers), Some(&reserved_curators));
        batch
            .add(new_members, drawer, Power::Edit)
            .add(new_members, group(meta), Power::Read)
            .add(new_curators, drawer, Power::Edit)
            .add(new_curators, group(meta), Power::Read)
            .add(new_managers, group(manager_meta), Power::Edit)
            .revoke(identifier(old_managers), group(manager_meta), false);
        // the owners reach MemberManagers through the root audience above; every other Admin who
        // stays is re-admitted
        for (who, power) in &managers {
            if *who != removed && *who != identifier(owners) {
                batch.add(*who, new_managers, *power);
            }
        }
        // an Admin entry of Members or Curators is the class above (the old MemberManagers), which
        // the new generation replaces rather than copies: copying it would hand its ex-Admins the
        // new roles
        for (who, power) in members
            .iter()
            .filter(|(who, power)| **who != removed && **power < Power::Admin)
        {
            batch.add(*who, new_members, *power);
        }
        for (who, power) in curators
            .iter()
            .filter(|(who, power)| **who != removed && **power < Power::Admin)
        {
            batch.add(*who, new_curators, *power);
        }
        batch
            .revoke(identifier(old_members), drawer, false)
            .revoke(identifier(old_members), group(meta), false)
            .revoke(identifier(old_curators), drawer, false)
            .revoke(identifier(old_curators), group(meta), false);
        let mut next = self.descriptor.clone();
        for entry in &mut next.roles {
            match entry.role {
                RoleKind::MemberManagers => entry.node = key(reserved_managers.id()),
                RoleKind::Members => entry.node = key(reserved_members.id()),
                RoleKind::Curators => entry.node = key(reserved_curators.id()),
                _ => {}
            }
        }
        self.carry_forward(&mut batch, version, key(reserved_curators.id()))
            .await?;
        self.commit_rewriting(Some(batch), next).await
    }
}

#[cfg(test)]
mod tests;
