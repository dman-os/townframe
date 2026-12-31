//! Who is in a drawer, and in what role (ADR 073 sections 4, 6 and 8): adding and removing people,
//! changing levels, including other drawers, and rotating the admin classes when an Admin leaves.
//!
//! Every operation is one `big_hive` plan with one membership batch, signed by one individual
//! (`by`), so it lands whole or not at all. The graph is the only store of who holds what; this
//! layer reads the descriptor to learn which node plays which role, asks Keyline whether `by` has
//! the standing the operation needs, and writes the certificates. The separate member list
//! records manager decisions in that same plan; it grants nothing.
//!
//! # Who may do what
//!
//! - **Let in, move or remove a member or curator**: a member manager (an Admin of the role, which
//!   owners reach through nesting). Keyline would also accept a plain member letting somebody in at or
//!   below their own level, riding their own standing; that grant would die with its issuer, and
//!   nothing here makes one.
//! - **Make somebody a member manager**: an Admin of MemberManagers (a manager or an owner).
//! - **Take that from them**, to remove them or to give them another role: costs a rotation
//!   ([`OpenDrawer::rotate`]), because whoever ever held Admin over a role keeps deny-only revocation
//!   power over it forever. An owner does it, as one batch.
//!
//! # One plan per operation, including the descriptor
//!
//! The descriptor names role nodes by key. A rotation and a new Links role found
//! groups, so they found them under reserved identities
//! ([`Hive::reserve_group`]): the new descriptor is known before the plan runs, and its rewrite is an
//! entry of the same plan as the nodes and memberships, all or nothing.

use std::collections::BTreeMap;
use std::sync::Arc;

use big_cabinet_core::anchoring::MemberRole;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::MemberId;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::InventoryEntry;
use big_cabinet_core::drawer::node::RoleEntry;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::AssignableRole;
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
#[cfg(test)]
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::SqlError;

use super::descriptor_doc;
use super::found::descriptor_edges;
use super::found::key;
use super::realm::Realm;
use crate::doc::commands;
use crate::doc::commands::Record;
use crate::hive::Founding;
use crate::hive::Hive;

mod directory;
mod record;
pub(super) use record::Change;
pub(super) use record::founder_entry;

#[cfg(test)]
mod retention;

#[derive(Debug, thiserror::Error)]
pub enum DrawerError {
    /// The hive does not hold the descriptor doc, or holds it with no descriptor in it yet (its
    /// content has not been delivered), or knows of no owner of the drawer it states who names it (a
    /// certificate has not been delivered, or the document states somebody else's drawer).
    #[error("the hive does not hold the descriptor doc")]
    Absent,
    /// The hive holds the descriptor doc but the acting realm cannot read it: it has not been
    /// admitted yet, or no longer reads the drawer's metadata.
    #[error("the acting realm cannot read the descriptor")]
    Unreadable,
    #[error("the document is not a well-formed drawer descriptor")]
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
    #[error("{0} has no role in the drawer that can be changed")]
    NotAMember(MemberId),
    /// The acting individual lacks the standing the operation needs: an Admin of `needs`.
    #[error("the acting individual does not administer {needs:?}")]
    Denied { needs: RoleKind },
    #[error("the plan was not committed: {0:?}")]
    Plan(PlanError<SqlError, SqlError>),
    #[error("the drawer already has an inventory named `{0}`")]
    InventoryExists(String),
    #[error(transparent)]
    Invite(#[from] super::invites::InviteHostError),
    #[error("the hive is draining")]
    Draining,
}

impl From<PlanError<SqlError, SqlError>> for DrawerError {
    fn from(error: PlanError<SqlError, SqlError>) -> Self {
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
    descriptor: DrawerDescriptor,
    // A broken source binding must not suppress unrelated metadata.
    founding: descriptor_doc::FoundingDirectory,
    // Rewrites must not overwrite roles that arrived after this descriptor was read.
    descriptor_heads: Vec<automerge::ChangeHash>,
}

/// The role whose node `grant` gives a membership of, at what power, and what the member list says.
fn seat_of(grant: Grant) -> (RoleKind, Power, MemberRole) {
    match grant {
        Grant::MemberRead => (RoleKind::Members, Power::Read, MemberRole::MemberRead),
        Grant::MemberEdit => (RoleKind::Members, Power::Edit, MemberRole::MemberEdit),
        Grant::Curator => (RoleKind::Curators, Power::Edit, MemberRole::Curator),
        Grant::MemberManager => (
            RoleKind::MemberManagers,
            Power::Admin,
            MemberRole::MemberManager,
        ),
        Grant::Relay => (RoleKind::Relays, Power::Read, MemberRole::Relay),
    }
}

/// The roles somebody holds a membership of. Admissions and grants can leave them more than one.
struct Seats {
    manager: bool,
    curator: bool,
    member: Option<Power>,
    relay: bool,
}

impl Seats {
    /// The one that gives the most, as the member list states it.
    fn role(&self) -> Option<MemberRole> {
        if self.manager {
            Some(MemberRole::MemberManager)
        } else if self.curator {
            Some(MemberRole::Curator)
        } else if let Some(power) = self.member {
            Some(match power.is_editor() {
                true => MemberRole::MemberEdit,
                false => MemberRole::MemberRead,
            })
        } else {
            self.relay.then_some(MemberRole::Relay)
        }
    }
}

fn identifier(node: GroupKey) -> Identifier {
    Identifier::from_bytes(node.0).expect("a descriptor names keys of nodes it found")
}

fn member_id(who: Identifier) -> MemberId {
    MemberId(GroupKey(who.to_bytes()))
}

fn group(node: GroupKey) -> GroupId {
    GroupId::from(identifier(node))
}

impl OpenDrawer {
    /// Open the drawer `acting` is a realm of: read its descriptor doc, and accept it only if an owner
    /// of the Drawer node it states names it back ([`descriptor_edges`]). A document can state any
    /// node, somebody else's too.
    pub async fn open(hive: &Arc<Hive>, acting: Realm) -> Result<Self, DrawerError> {
        let document = crate::hive::document_id(&acting.drawer.doc())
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
        let node =
            Identifier::from_bytes(descriptor.drawer.0).map_err(|_| DrawerError::NotADescriptor)?;
        if !descriptor_edges(hive, node)
            .await
            .contains(&Identifier::from(document))
        {
            return Err(DrawerError::Absent);
        }
        Ok(Self {
            hive: Arc::clone(hive),
            acting,
            descriptor,
            descriptor_heads,
            founding,
        })
    }

    pub fn descriptor(&self) -> &DrawerDescriptor {
        &self.descriptor
    }

    pub fn drawer(&self) -> DrawerId {
        self.acting.drawer
    }

    /// The Drawer node.
    pub(super) fn node(&self) -> Identifier {
        identifier(self.descriptor.drawer)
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
    pub fn cipher_meta_doc(&self) -> Option<&big_cabinet_core::DocId> {
        self.founding
            .member_metadata(&self.descriptor, &self.drawer().doc())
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
    #[cfg(test)]
    pub(super) async fn commit(
        &self,
        signer: IndividualId,
        batch: MembershipBatch,
    ) -> Result<big_hive::PlanOutputs, DrawerError> {
        let mut plan = Plan::<_, SqlError>::new(&self.hive);
        plan.memberships(signer, batch);
        Ok(self.hive.write_docs(plan).await?)
    }

    /// Only an owner may rewrite the descriptor. Apply the rewrite in the plan
    /// that changes the roles and (on rotation) retires the manager's record.
    async fn commit_rewriting(
        &mut self,
        mut plan: Plan<sqlite_rs::Database, SqlError>,
        next: DrawerDescriptor,
    ) -> Result<(), DrawerError> {
        let document: DocumentId = crate::hive::document_id(&self.drawer().doc())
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
        let outputs = match self.hive.write_docs(plan).await {
            // The command's id is taken, and whoever took it is who the caller answers from.
            Err(PlanError::Rows(SqlError::NoRows)) => return Ok(()),
            written => written?,
        };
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
        let (node, power, role) = seat_of(grant);
        let node = self.administered(node).await?;
        let mut batch = MembershipBatch::new();
        batch.add(who, group(node), power);
        Ok((batch, role))
    }

    /// Let `who` in as what `grant` names, beside any role they have already.
    pub async fn admit(&self, who: Identifier, grant: Grant) -> Result<(), DrawerError> {
        let (batch, role) = self.prepare_grant(who, grant).await?;
        self.commit_change(batch, who, Change::Grant(role), None)
            .await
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

    /// Which roles `who` has a membership of, and not merely reaches through another: an Admin entry of
    /// Members or Curators is the class that administers it, and the owners' node is one in
    /// MemberManagers.
    async fn seats(&self, who: Identifier) -> Result<Seats, DrawerError> {
        let held = async |role| {
            let node = self.role(role)?;
            Ok::<_, DrawerError>(self.roster(node).await.get(&who).copied())
        };
        let below_admin = |power: &Power| *power < Power::Admin;
        let owners = identifier(self.role(RoleKind::Owners)?);
        Ok(Seats {
            manager: who != owners && held(RoleKind::MemberManagers).await?.is_some(),
            curator: held(RoleKind::Curators)
                .await?
                .filter(below_admin)
                .is_some(),
            member: held(RoleKind::Members).await?.filter(below_admin),
            relay: held(RoleKind::Relays).await?.is_some(),
        })
    }

    /// Take `who` out of the drawer: every role they hold, in one batch with the record of it, and
    /// their placeholder profile. What they admitted stays, under the remover's signature, and so does
    /// what a curator listed: it is written in the drawer's rosters, and not judged by who may write
    /// there now. A command's row in `done` commits with it.
    pub(crate) async fn remove(
        &mut self,
        who: Identifier,
        done: Option<&Record>,
    ) -> Result<(), DrawerError> {
        let seats = self.seats(who).await?;
        let Some(role) = seats.role() else {
            return Err(DrawerError::NotAMember(member_id(who)));
        };
        if seats.manager {
            return self.rotate(who, None, done).await;
        }
        let mut batch = MembershipBatch::new();
        for (role, held) in [
            (RoleKind::Members, seats.member.is_some()),
            (RoleKind::Curators, seats.curator),
            (RoleKind::Relays, seats.relay),
        ] {
            if held {
                let node = self.administered(role).await?;
                batch.revoke(who, group(node), true);
            }
        }
        if seats.relay {
            self.administered(RoleKind::Owners).await?;
        }
        if seats.member.is_some() || seats.curator {
            self.active_curators().await?;
            self.revoke_profiles(&mut batch, who).await?;
        }
        self.commit_change(batch, who, Change::Remove(role), done)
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
        self.commit_change(batch, who, Change::Grant(MemberRole::Relay), None)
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

    /// Move `who` to `role` from whichever roles they hold, in one batch. The old memberships are
    /// revoked (keeping what they admitted), and what a curator who stops being one listed stands, as
    /// in [`Self::remove`]. Their profile is still a member's, so its grant stays. Someone with no role
    /// is refused: this is not a way in. A command's row in `done` commits with the change, and is not
    /// written if there is none to make.
    pub(crate) async fn set_role(
        &mut self,
        who: Identifier,
        role: AssignableRole,
        done: Option<&Record>,
    ) -> Result<(), DrawerError> {
        self.require_manager().await?;
        let seats = self.seats(who).await?;
        if !seats.manager && !seats.curator && seats.member.is_none() {
            return Err(DrawerError::NotAMember(member_id(who)));
        }
        if seats.manager && role != AssignableRole::MemberManager {
            return self.rotate(who, Some(role), done).await;
        }
        let (seat, power, recorded) = seat_of(role.into());
        let mut batch = MembershipBatch::new();
        let mut changed = false;
        for (kind, held) in [
            (
                RoleKind::MemberManagers,
                seats.manager.then_some(Power::Admin),
            ),
            (RoleKind::Curators, seats.curator.then_some(Power::Edit)),
            (RoleKind::Members, seats.member),
        ] {
            let wanted = (kind == seat).then_some(power);
            if held == wanted {
                continue;
            }
            changed = true;
            let node = group(self.administered(kind).await?);
            if held.is_some() {
                batch.revoke(who, node, true);
            }
            if let Some(power) = wanted {
                batch.add(who, node, power);
            }
        }
        if !changed {
            return Ok(());
        }
        self.active_curators().await?;
        self.commit_change(batch, who, Change::Role(recorded), done)
            .await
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
        batch.add(links, GroupId::from(self.node()), Power::Edit);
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

    /// Add a named blob inventory: a doc rooted in ClearMeta at Read (so metadata readers read it) and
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
        let clear_meta = self.role(RoleKind::ClearMeta)?;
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
                    (Principal::Id(identifier(clear_meta)), Power::Read),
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

    // A retired Curators node still has members. Rotation cuts its Edit supply
    // to the drawer; a handle opened before that cut must not use the old seats.
    async fn active_curators(&self) -> Result<Identifier, DrawerError> {
        let curators = identifier(self.role(RoleKind::Curators)?);
        let drawer = self.node();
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

    /// The direct memberships of `role`'s node, by member and level.
    async fn roster(&self, role: GroupKey) -> BTreeMap<Identifier, Power> {
        let node = identifier(role);
        self.hive
            .members_of(&[node], Reach::Direct)
            .await
            .remove(&node)
            .unwrap_or_default()
    }

    /// Take MemberManagers from `who`, an Admin member of it, and rotate: a fresh generation of
    /// MemberManagers, Members and Curators, re-admitting everyone who stays, in one plan signed by
    /// an owner. `who` joins it as `reseat`, or is out of the drawer without one. An ex-Admin keeps
    /// deny-only revocation power over what they administered forever, so the roles are replaced
    /// rather than edited, and nothing they can still revoke is live afterwards. The member list keeps
    /// its MemberDocs root and the cipher metadata doc its CipherMeta root, but the new generation
    /// replaces the old manager Edit grants, and the direct placeholder grant of somebody removed is
    /// revoked. Only the new Curators generation keeps the revocable Edit grant on the verified roster.
    ///
    /// Memberships are re-issued without `retain_others`: re-admission is the point, and the old
    /// generation is retired from the Drawer node, ClearMeta, CipherMeta and MemberDocs in the same
    /// batch. The new
    /// nodes are founded under reserved identities, so the descriptor's rewrite is an entry of the
    /// same plan.
    /// Rotation is refused if this build does not understand every role: an unhandled role may
    /// need its grants rewired to cut off the old generation or preserve the survivors' access.
    pub(crate) async fn rotate(
        &mut self,
        who: Identifier,
        reseat: Option<AssignableRole>,
        done: Option<&Record>,
    ) -> Result<(), DrawerError> {
        let version = self.hive.certificate_version().await;
        self.rotate_at(version, who, reseat, done).await
    }

    /// [`Self::rotate`], provided no certificate arrives after `version`. The new generation is a copy
    /// of who is in the old one, and a copy of somebody whose removal it missed would let them back in.
    async fn rotate_at(
        &mut self,
        version: keyline::contract::Version,
        removed: Identifier,
        reseat: Option<AssignableRole>,
        done: Option<&Record>,
    ) -> Result<(), DrawerError> {
        let owners = self.administered(RoleKind::Owners).await?;
        rotation_knows_every_role(&self.descriptor.roles)?;
        // Never transfer authority to a document on the strength of a descriptor pointer alone.
        let roster_chain = self.verified_roster_chain().await?;
        let cipher_meta_doc = self.rotation_metadata().await?;
        let [
            old_managers,
            old_members,
            old_curators,
            clear_meta,
            manager_meta,
            cipher_meta,
            member_docs,
        ] = [
            self.role(RoleKind::MemberManagers)?,
            self.role(RoleKind::Members)?,
            self.role(RoleKind::Curators)?,
            self.role(RoleKind::ClearMeta)?,
            self.role(RoleKind::ManagerMeta)?,
            self.role(RoleKind::CipherMeta)?,
            self.role(RoleKind::MemberDocs)?,
        ];
        let old_links = self.descriptor.role(&RoleKind::Links);
        let drawer = GroupId::from(self.node());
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
            .add(new_members, group(clear_meta), Power::Read)
            .add(new_curators, drawer, Power::Edit)
            .add(new_curators, group(clear_meta), Power::Read)
            .add(new_managers, group(manager_meta), Power::Edit)
            .revoke(identifier(old_managers), group(manager_meta), false)
            .add(new_managers, member_list, Power::Edit)
            .revoke(identifier(old_managers), member_list, false);
        // Every shard's ClearMeta and Owners roots stay put, and the old Curators class must lose Edit.
        for shard in roster_chain {
            batch.add(new_curators, shard, Power::Edit).revoke(
                identifier(old_curators),
                shard,
                false,
            );
        }
        let change = if let Some(role) = reseat {
            let (seat, power, recorded) = seat_of(role.into());
            let node = match seat {
                RoleKind::Members => new_members,
                RoleKind::Curators => new_curators,
                other => unreachable!("{other:?} is not a seat to leave MemberManagers for"),
            };
            batch.add(removed, node, power);
            Change::Role(recorded)
        } else {
            self.revoke_profiles(&mut batch, removed).await?;
            let relays = self.role(RoleKind::Relays)?;
            if self.roster(relays).await.contains_key(&removed) {
                batch.revoke(removed, group(relays), true);
            }
            Change::Remove(MemberRole::MemberManager)
        };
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
            .revoke(identifier(old_members), group(clear_meta), false)
            .revoke(identifier(old_curators), drawer, false)
            .revoke(identifier(old_curators), group(clear_meta), false);
        // Every rotation must revoke the old curators' Edit on the member-only
        // metadata doc and the old generations' Read through the member-only roles.
        for node in [cipher_meta, member_docs].map(group) {
            batch
                .add(new_members, node, Power::Read)
                .add(new_curators, node, Power::Read)
                .revoke(identifier(old_members), node, false)
                .revoke(identifier(old_curators), node, false);
        }
        batch
            .add(new_curators, cipher_meta_doc, Power::Edit)
            .revoke(identifier(old_curators), cipher_meta_doc, false);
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
        batch.annotate_at(version, |_| Box::pin(async { Some(vec![]) }));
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
        let mut plan = Plan::new(&self.hive);
        self.record_change(&mut plan, removed, change).await?;
        if let Some(done) = done {
            commands::record_in(&mut plan, done.clone());
        }
        plan.memberships(self.acting.steward, batch);
        self.commit_rewriting(plan, next).await
    }
}

/// Rotation must understand every role in the descriptor: an unhandled role may need its grants
/// rewired to cut off the old generation or preserve the survivors' access. Keep this exhaustive so
/// adding a role requires deciding how rotation handles it.
fn rotation_knows_every_role(roles: &[RoleEntry]) -> Result<(), DrawerError> {
    for entry in roles {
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
            | RoleKind::ClearMeta
            | RoleKind::ManagerMeta
            | RoleKind::CipherMeta
            | RoleKind::MemberDocs
            | RoleKind::Links => {}
        }
    }
    Ok(())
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
pub(super) mod tests;
