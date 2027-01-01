//! Who is in a drawer, and in what role (ADR 073 sections 4, 6 and 8): adding and removing people,
//! changing levels, including other drawers, and rotating the admin classes when an Admin leaves.
//!
//! Every operation is one `big_hive` plan with one membership batch, signed by one individual
//! (`by`), so it lands whole or not at all. The graph is the only store of who holds what; this
//! layer reads the descriptor to learn which node plays which role, asks Keyline whether `by` has
//! the standing the operation needs, and writes the certificates. The separate member list
//! records manager decisions in that same plan; it grants nothing. Provisional invitations
//! by plain members give standing without a list entry (ADR 086 §2).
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

use big_cabinet_core::anchoring::MemberRole;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::InventoryEntry;
use big_cabinet_core::drawer::node::RoleEntry;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::ContentRole;
use big_cabinet_core::drawer::views::MemberLevel as Level;
use big_cabinet_core::invite::KnownInviteGrantRole as Grant;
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

mod directory;
mod record;
pub(super) use record::Change;
pub(super) use record::founder_entry;

#[cfg(test)]
mod retention;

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
    #[error("cannot read or update the drawer member list: {0}")]
    MemberList(String),
    #[error("the drawer has no {0:?} role")]
    NoRole(RoleKind),
    #[error(
        "cannot rotate drawer authority with unknown role {0:?}; upgrade and reopen the drawer"
    )]
    UnknownRotationRole(String),
    #[error("{0} is neither a member nor a curator of the drawer")]
    NotAMember(GroupKey),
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
    // A broken source binding must not suppress unrelated metadata.
    founding: descriptor_doc::FoundingDirectory,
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
            < Some(Power::Read)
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
        let (descriptor, descriptor_heads, founding) = handle
            .read(|doc| {
                Ok((
                    descriptor_doc::read(doc)?,
                    doc.get_heads(),
                    descriptor_doc::founding(doc)?,
                ))
            })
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
            founding,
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

    pub fn member_list_doc(&self) -> &big_cabinet_core::DocId {
        &self.descriptor.member_list
    }

    /// The member-only metadata doc, only if the original binding still holds.
    /// Callers also have to check the acting realm's live authority on the doc.
    pub fn sensitive_meta_doc(&self) -> Option<&big_cabinet_core::DocId> {
        self.founding
            .member_metadata(&self.descriptor, &self.reference.descriptor)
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

    /// Only an owner may rewrite the descriptor. Apply the rewrite in the plan
    /// that changes the roles and (on rotation) retires the manager's record.
    async fn commit_rewriting(
        &mut self,
        mut plan: Plan<sqlite_rs::Database>,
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
        let slot = plan.edit(
            &handle,
            self.acting.steward,
            big_hive::DocEdit::new(move |tx| {
                // the descriptor is this crate's own datum: failing to write it is a bug
                descriptor_doc::write(tx, &written).expect("a descriptor is a writable datum");
                Ok(())
            })
            // A stale descriptor can miss roles that arrived after it was read.
            .if_heads(self.descriptor_heads.clone()),
        );
        let outputs = self.hive.write_docs(plan).await?;
        self.descriptor_heads = outputs.heads(&slot).to_vec();
        self.descriptor = next;
        Ok(())
    }

    /// Derive the graph edge and its public role together, whether a manager
    /// grants it directly or by admitting a bid.
    pub(super) async fn prepare_grant(
        &self,
        who: Identifier,
        grant: Grant,
    ) -> Result<(MembershipBatch, MemberRole), DrawerError> {
        let (node, power, role) = match grant {
            Grant::MemberRead => (RoleKind::Members, Power::Read, MemberRole::MemberRead),
            Grant::MemberEdit => (RoleKind::Members, Power::Edit, MemberRole::MemberEdit),
            Grant::Curator => (RoleKind::Curators, Power::Edit, MemberRole::Curator),
            Grant::MemberManager => (
                RoleKind::MemberManagers,
                Power::Admin,
                MemberRole::MemberManager,
            ),
            Grant::Relay => (RoleKind::Relays, Power::Read, MemberRole::Relay),
        };
        let node = self.administered(node).await?;
        let mut batch = MembershipBatch::new();
        batch.add(who, group(node), power);
        Ok((batch, role))
    }

    async fn grant(&self, who: Identifier, grant: Grant) -> Result<(), DrawerError> {
        let (batch, role) = self.prepare_grant(who, grant).await?;
        self.commit_change(batch, who, Change::Grant(role)).await
    }

    /// Add `who` to Members at `level`. Needs Admin over Members: a member manager or an owner.
    pub async fn add_member(&self, who: Identifier, level: Level) -> Result<(), DrawerError> {
        let grant = match level {
            Level::Read => Grant::MemberRead,
            Level::Edit => Grant::MemberEdit,
        };
        self.grant(who, grant).await
    }

    /// Add `who` to Curators (an Edit membership of a transit role).
    pub async fn add_curator(&self, who: Identifier) -> Result<(), DrawerError> {
        self.grant(who, Grant::Curator).await
    }

    /// Add `who` to MemberManagers as an Admin member. Needs Admin over MemberManagers.
    pub async fn add_member_manager(&self, who: Identifier) -> Result<(), DrawerError> {
        self.grant(who, Grant::MemberManager).await
    }

    /// Retire the direct placeholder grants from ManagerMeta, never any document
    /// merely named by the public list. After readmission the old decision still
    /// exists, but revoking an already retired edge would abort the new removal.
    async fn revoke_profiles(
        &self,
        batch: &mut MembershipBatch,
        who: Identifier,
    ) -> Result<(), DrawerError> {
        let admitted =
            super::invites::admitted_profile_docs(&self.hive, self.manager_meta_doc(), who).await?;
        if admitted.is_empty() {
            return Ok(());
        }
        let profiles: Vec<_> = admitted
            .iter()
            .map(|id| {
                crate::hive::document_id(id)
                    .map(Identifier::from)
                    .map_err(|_| DrawerError::MemberList(format!("invalid admitted profile {id}")))
            })
            .collect::<Result<_, _>>()?;
        for (profile, grants) in self.hive.delegations_about(&profiles).await {
            if grants
                .iter()
                .any(|edge| edge.audience == who && edge.conveys.is_some())
            {
                batch.revoke(who, DocumentId::from(profile), false);
            }
        }
        Ok(())
    }

    /// Remove `who` from Members and retire direct placeholder grants. `retain_others` keeps
    /// what `who` themselves admitted alive under the remover's signature.
    pub async fn remove_member(&self, who: Identifier) -> Result<(), DrawerError> {
        let members = self.administered(RoleKind::Members).await?;
        let mut batch = MembershipBatch::new();
        batch.revoke(who, group(members), true);
        self.revoke_profiles(&mut batch, who).await?;
        let previous = self.hive.agent_access_on(who, identifier(members)).await;
        let role = if previous == Some(Power::Edit) {
            MemberRole::MemberEdit
        } else {
            MemberRole::MemberRead
        };
        self.commit_change(batch, who, Change::Remove(role)).await
    }

    /// Remove a curator seat, preserving observed decisions that would otherwise lapse
    /// on documents the drawer can still list independently of that seat.
    pub async fn remove_curator(&self, who: Identifier) -> Result<(), DrawerError> {
        let version = self.hive.certificate_version().await;
        let curators = self.administered(RoleKind::Curators).await?;
        self.active_curators().await?;
        let mut batch = MembershipBatch::new();
        batch.revoke(who, group(curators), true);
        self.revoke_profiles(&mut batch, who).await?;
        self.carry_forward(&mut batch, version, curators).await?;
        self.commit_change(batch, who, Change::Remove(MemberRole::Curator))
            .await
    }

    /// Add `who` to Relays: it is served the drawer's ciphertext and metadata but cannot read the
    /// content. A relay joins its role at Read, since the role's own supply caps the content at
    /// Relay and a Relay-level membership would cap the metadata at Relay too. Needs Admin over
    /// Relays: an owner. A replay may observe an existing live grant, but can never
    /// reinstate a revoked seat. A new enrollment needs a fresh proxy.
    pub async fn add_relay(&self, who: Identifier) -> Result<(), DrawerError> {
        let Some(batch) = self.relay_grant(who).await? else {
            return Ok(());
        };
        self.commit_change(batch, who, Change::Grant(MemberRole::Relay))
            .await
    }

    async fn relay_grant(&self, who: Identifier) -> Result<Option<MembershipBatch>, DrawerError> {
        let version = self.hive.certificate_version().await;
        let relays = self.administered(RoleKind::Relays).await?;
        self.administered(RoleKind::Owners).await?;
        let role = identifier(relays);
        let power = self.hive.agent_access_on(who, role).await;
        let grants = self.hive.delegations_about(&[role]).await;
        let mut direct = grants[&role].iter().filter(|edge| edge.audience == who);
        if power == Some(Power::Read)
            && direct
                .clone()
                .any(|edge| edge.power == Power::Read && edge.conveys == Some(Power::Read))
        {
            return Ok(None);
        }
        if power.is_some() || direct.next().is_some() {
            return Err(DrawerError::Denied {
                needs: RoleKind::Relays,
            });
        }
        // The authority check, including the absence of historical grants, and the
        // write must see one Keyline version even if signing overlaps a revocation.
        let mut batch = MembershipBatch::new();
        batch
            .add(who, group(relays), Power::Read)
            .annotate_at(version, |_| Box::pin(async { Some(vec![]) }));
        Ok(Some(batch))
    }

    /// Remove `who` from Relays.
    pub async fn remove_relay(&self, who: Identifier) -> Result<(), DrawerError> {
        let relays = self.administered(RoleKind::Relays).await?;
        self.administered(RoleKind::Owners).await?;
        let mut batch = MembershipBatch::new();
        batch.revoke(who, group(relays), true);
        self.commit_change(batch, who, Change::Remove(MemberRole::Relay))
            .await
    }

    /// Move `who` to `role` from whichever of the Members and Curators seats they hold, in one
    /// batch. A person can hold both seats, so both are looked at. The old membership is revoked
    /// (keeping what they admitted), and the listings of a curator who stops being one are carried
    /// forward as in [`Self::remove_curator`]. Their profile is still a member's, so its grant
    /// stays. Someone with no seat is refused: this is not a way in.
    pub async fn set_role(&self, who: Identifier, role: ContentRole) -> Result<(), DrawerError> {
        let version = self.hive.certificate_version().await;
        let members = self.administered(RoleKind::Members).await?;
        let curators = self.administered(RoleKind::Curators).await?;
        let (seat, power, recorded) = match role {
            ContentRole::MemberRead => (members, Power::Read, MemberRole::MemberRead),
            ContentRole::MemberEdit => (members, Power::Edit, MemberRole::MemberEdit),
            ContentRole::Curator => (curators, Power::Edit, MemberRole::Curator),
        };
        // An Admin entry is the class that administers the seat, not somebody in it.
        let held = async |node| {
            let power = self.roster(node).await.get(&who).copied();
            power.filter(|power| *power < Power::Admin)
        };
        let (member, curator) = futures::join!(held(members), held(curators));
        if member.is_none() && curator.is_none() {
            return Err(DrawerError::NotAMember(GroupKey(who.to_bytes())));
        }
        let mut batch = MembershipBatch::new();
        let mut changed = false;
        for (node, held) in [(members, member), (curators, curator)] {
            let wanted = (node == seat).then_some(power);
            if held == wanted {
                continue;
            }
            changed = true;
            if held.is_some() {
                batch.revoke(who, group(node), true);
            }
            if let Some(power) = wanted {
                batch.add(who, group(node), power);
            }
        }
        if !changed {
            return Ok(());
        }
        if curator.is_some() && role != ContentRole::Curator {
            self.active_curators().await?;
            self.carry_forward(&mut batch, version, curators).await?;
        }
        self.commit_change(batch, who, Change::Role(recorded)).await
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
        // The descriptor names the role, and only an owner may write that.
        self.administered(RoleKind::Owners).await?;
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
        let mut plan = Plan::new(&self.hive);
        plan.memberships(self.acting.steward, batch);
        self.commit_rewriting(plan, next).await
    }

    /// Add a named blob inventory: a doc rooted in Meta at Read (so metadata readers read it) and
    /// Owners at Edit, with revocable Edit grants to Members (Read members attenuate to Read) and
    /// Curators, plus the descriptor's rewrite naming it, as one plan. Needs Admin over Owners,
    /// since only an owner may write the descriptor. Answers the inventory's doc.
    pub async fn add_inventory(
        &mut self,
        name: &str,
    ) -> Result<big_cabinet_core::DocId, DrawerError> {
        if self.descriptor.inventory(name).is_some() {
            return Err(DrawerError::InventoryExists(name.to_owned()));
        }
        let owners = self.administered(RoleKind::Owners).await?;
        let meta = self.role(RoleKind::Meta)?;
        let members = self.role(RoleKind::Members)?;
        let curators = self.role(RoleKind::Curators)?;
        let reserved = self.hive.reserve_doc();
        let inventory_doc = reserved.id();
        let inventory = crate::hive::doc_id(inventory_doc);
        let mut next = self.descriptor.clone();
        next.inventories.push(InventoryEntry {
            name: name.to_owned(),
            doc: inventory.clone(),
            extra: Default::default(),
        });
        let mut plan = Plan::new(&self.hive);
        plan.found(
            self.acting.steward,
            Founding::new()
                .rooted(vec![
                    (Principal::Id(identifier(meta)), Power::Read),
                    (Principal::Id(identifier(owners)), Power::Edit),
                ])
                .reserved(&reserved)
                .into_new_doc(),
        )
        .expect("a seeded doc is storable");
        let mut batch = MembershipBatch::new();
        batch
            .add(identifier(members), inventory_doc, Power::Edit)
            .add(identifier(curators), inventory_doc, Power::Edit);
        plan.memberships(self.acting.steward, batch);
        self.commit_rewriting(plan, next).await?;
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
    /// still revoke is live afterwards. The member list keeps its Meta root and the
    /// sensitive doc its Sensitive root, but the new generation replaces the old manager Edit
    /// grants and the removed manager's direct placeholder grant is revoked. Only the new
    /// Curators generation keeps the revocable Edit grant on the verified roster.
    ///
    /// Memberships are re-issued without `retain_others`: re-admission is the point, and the old
    /// generation is retired from the Drawer node, Meta and Sensitive in the same batch. The new
    /// nodes are founded under reserved identities, so the descriptor's rewrite is an entry of the
    /// same plan.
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
        // Never transfer authority to a document on the strength of a descriptor pointer alone.
        let roster_chain = self.verified_roster_chain().await?;
        let (sensitive, sensitive_meta) = self.rotation_metadata().await?;
        let old_links = self.descriptor.role(&RoleKind::Links);
        let drawer = group(self.reference.drawer.node());
        let (managers, members, curators) = futures::join!(
            self.roster(old_managers),
            self.roster(old_members),
            self.roster(old_curators)
        );
        let links_members = match old_links {
            Some(links) => Some(self.roster(links).await),
            None => None,
        };

        let [reserved_managers, reserved_members, reserved_curators] =
            std::array::from_fn(|_| self.hive.reserve_group());
        let reserved_links = old_links.map(|_| self.hive.reserve_group());
        let mut batch = MembershipBatch::new();
        let new_managers = batch.found_group(
            Roots::Explicit(vec![(Principal::Id(identifier(owners)), Power::Admin)]),
            Some(&reserved_managers),
        );
        let admins = |who| Roots::Explicit(vec![(Principal::Founded(who), Power::Admin)]);
        let new_members = batch.found_group(admins(new_managers), Some(&reserved_members));
        let new_curators = batch.found_group(admins(new_managers), Some(&reserved_curators));
        let member_list = crate::hive::document_id(&self.descriptor.member_list)
            .map_err(|_| DrawerError::NotADescriptor)?;
        batch
            .add(new_members, drawer, Power::Edit)
            .add(new_members, group(meta), Power::Read)
            .add(new_curators, drawer, Power::Edit)
            .add(new_curators, group(meta), Power::Read)
            .add(new_managers, group(manager_meta), Power::Edit)
            .revoke(identifier(old_managers), group(manager_meta), false)
            .add(new_managers, member_list, Power::Edit)
            .revoke(identifier(old_managers), member_list, false);
        // Every shard's Meta and Owners roots stay put, and the old Curators class must lose Edit.
        for shard in roster_chain {
            batch.add(new_curators, shard, Power::Edit).revoke(
                identifier(old_curators),
                shard,
                false,
            );
        }
        self.revoke_profiles(&mut batch, removed).await?;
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
        copy_non_admin(&mut batch, &members, removed, new_members);
        copy_non_admin(&mut batch, &curators, removed, new_curators);
        if let (Some(old_links), Some(reserved_links), Some(links_members)) =
            (old_links, &reserved_links, &links_members)
        {
            let new_links = batch.found_group(admins(new_managers), Some(reserved_links));
            batch
                .add(new_links, drawer, Power::Edit)
                .revoke(identifier(old_links), drawer, false);
            copy_non_admin(&mut batch, links_members, removed, new_links);
        }
        batch
            .revoke(identifier(old_members), drawer, false)
            .revoke(identifier(old_members), group(meta), false)
            .revoke(identifier(old_curators), drawer, false)
            .revoke(identifier(old_curators), group(meta), false);
        // Every rotation must revoke the old curators' Edit on the member-only
        // metadata doc and the old generations' Read through the member-only role.
        batch
            .add(new_members, sensitive, Power::Read)
            .add(new_curators, sensitive, Power::Read)
            .revoke(identifier(old_members), sensitive, false)
            .revoke(identifier(old_curators), sensitive, false)
            .add(new_curators, sensitive_meta, Power::Edit)
            .revoke(identifier(old_curators), sensitive_meta, false);
        // Transfer revocable Edit grants on every named inventory so old
        // Members and Curators generations cannot keep writing pin lists.
        for entry in &self.descriptor.inventories {
            let inventory =
                crate::hive::document_id(&entry.doc).map_err(|_| DrawerError::NotADescriptor)?;
            batch
                .add(new_members, inventory, Power::Edit)
                .add(new_curators, inventory, Power::Edit)
                .revoke(identifier(old_members), inventory, false)
                .revoke(identifier(old_curators), inventory, false);
        }
        let mut next = self.descriptor.clone();
        for entry in &mut next.roles {
            match entry.role {
                RoleKind::MemberManagers => entry.node = key(reserved_managers.id()),
                RoleKind::Members => entry.node = key(reserved_members.id()),
                RoleKind::Curators => entry.node = key(reserved_curators.id()),
                RoleKind::Links => {
                    if let Some(reserved_links) = &reserved_links {
                        entry.node = key(reserved_links.id());
                    }
                }
                _ => {}
            }
        }
        self.carry_forward(&mut batch, version, key(reserved_curators.id()))
            .await?;
        let mut plan = Plan::new(&self.hive);
        self.record_change(
            &mut plan,
            removed,
            Change::Remove(MemberRole::MemberManager),
        )
        .await?;
        plan.memberships(self.acting.steward, batch);
        self.commit_rewriting(plan, next).await
    }
}

fn copy_non_admin(
    batch: &mut MembershipBatch,
    roster: &std::collections::BTreeMap<Identifier, Power>,
    removed: Identifier,
    target: big_hive::GroupRef,
) {
    for (who, power) in roster
        .iter()
        .filter(|(who, power)| **who != removed && **power < Power::Admin)
    {
        batch.add(*who, target, *power);
    }
}

#[cfg(test)]
mod tests;
