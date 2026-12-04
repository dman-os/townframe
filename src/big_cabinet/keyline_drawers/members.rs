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
    /// The acting individual lacks the standing the operation needs: an Admin of `needs`.
    #[error("the acting individual does not administer {needs:?}")]
    Denied { needs: RoleKind },
    #[error("the plan was not committed: {0:?}")]
    Plan(PlanError<Infallible, Infallible>),
    #[error("the drawer already has an inventory named `{0}`")]
    InventoryExists(String),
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
        let descriptor = handle
            .read(descriptor_doc::read)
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
        })
    }

    pub fn descriptor(&self) -> &DrawerDescriptor {
        &self.descriptor
    }

    pub fn reference(&self) -> &DrawerRef {
        &self.reference
    }

    fn role(&self, role: RoleKind) -> Result<GroupKey, DrawerError> {
        self.descriptor.role(&role).ok_or(DrawerError::NoRole(role))
    }

    /// The role's node, if `by` holds Admin over it.
    async fn administered(&self, role: RoleKind) -> Result<GroupKey, DrawerError> {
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
    async fn commit(
        &self,
        signer: IndividualId,
        batch: MembershipBatch,
    ) -> Result<big_hive::PlanOutputs, DrawerError> {
        let mut plan = Plan::<_, Infallible>::new(&self.hive);
        plan.memberships(signer, batch);
        Ok(self.hive.write_docs(plan).await?)
    }

    /// Commit `batch` and, in the same plan, rewrite the descriptor to `next`: a change of roles
    /// lands together with the nodes it names (founded under reserved identities), or not at all.
    async fn commit_rewriting(
        &mut self,
        batch: MembershipBatch,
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
        plan.edit(
            &handle,
            self.acting.steward,
            big_hive::DocEdit::<(), Infallible>::new(move |tx| {
                // the descriptor is this crate's own datum: failing to write it is a bug
                descriptor_doc::write(tx, &written).expect("a descriptor is a writable datum");
                Ok(())
            }),
        );
        plan.memberships(self.acting.steward, batch);
        self.hive.write_docs(plan).await?;
        self.descriptor = next;
        Ok(())
    }

    /// Add `who` to Members at `level`. Needs Admin over Members: a member manager or an owner.
    pub async fn add_member(&self, who: Identifier, level: Level) -> Result<(), DrawerError> {
        let members = self.administered(RoleKind::Members).await?;
        let mut batch = MembershipBatch::new();
        batch.add(who, group(members), power_of(level));
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Add `who` to Curators (an Edit membership of a transit role).
    pub async fn add_curator(&self, who: Identifier) -> Result<(), DrawerError> {
        let curators = self.administered(RoleKind::Curators).await?;
        let mut batch = MembershipBatch::new();
        batch.add(who, group(curators), Power::Edit);
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Add `who` to MemberManagers as an Admin member. Needs Admin over MemberManagers.
    pub async fn add_member_manager(&self, who: Identifier) -> Result<(), DrawerError> {
        let managers = self.administered(RoleKind::MemberManagers).await?;
        let mut batch = MembershipBatch::new();
        batch.add(who, group(managers), Power::Admin);
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Remove `who` from Members. One certificate. `retain_others` keeps what `who` themselves
    /// admitted alive under the remover's signature (survivors are not collateral).
    pub async fn remove_member(&self, who: Identifier) -> Result<(), DrawerError> {
        let members = self.administered(RoleKind::Members).await?;
        let mut batch = MembershipBatch::new();
        batch.revoke(who, group(members), true);
        self.commit(self.acting.steward, batch).await.map(drop)
    }

    /// Remove `who` from Curators: they stop signing the listing, and what they signed lapses.
    pub async fn remove_curator(&self, who: Identifier) -> Result<(), DrawerError> {
        let curators = self.administered(RoleKind::Curators).await?;
        let mut batch = MembershipBatch::new();
        batch.revoke(who, group(curators), true);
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
        self.commit_rewriting(batch, next).await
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
        plan.edit(
            &handle,
            self.acting.steward,
            big_hive::DocEdit::<(), Infallible>::new(move |tx| {
                descriptor_doc::write(tx, &written).expect("a descriptor is a writable datum");
                Ok(())
            }),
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
        self.hive.write_docs(plan).await?;
        self.descriptor = next;
        Ok(inventory)
    }

    /// A curator attests a doc the Drawer node reaches (an owned doc, or one supplied from
    /// elsewhere): a delegation of the doc to the Drawer node signed by `by`, which the listing
    /// counts while `by` stands in Curators.
    pub async fn attest(&self, doc: DocumentId) -> Result<(), DrawerError> {
        let mut batch = MembershipBatch::new();
        batch.add(identifier(self.reference.drawer.node()), doc, Power::Read);
        self.commit(self.acting.device, batch).await.map(drop)
    }

    /// Supply `doc` into the Shared role, signed by `by` (an individual of the hive) riding their
    /// own standing over the doc: the individual that acts on the doc, which is this realm's device
    /// only for a doc of this drawer's realm. The doc stays rooted where it is and its owner can
    /// pull the supply. The role must exist (founded with the drawer).
    pub async fn supply(&self, doc: DocumentId, by: IndividualId) -> Result<(), DrawerError> {
        let shared = self.role(RoleKind::Shared)?;
        let mut batch = MembershipBatch::new();
        batch.add(identifier(shared), doc, Power::Edit);
        self.commit(by, batch).await.map(drop)
    }

    /// Whether `by` currently stands in Curators, the signature the listing counts.
    pub async fn is_curator(&self) -> Result<bool, DrawerError> {
        let curators = self.role(RoleKind::Curators)?;
        Ok(self
            .hive
            .standing(
                identifier(curators),
                &[Identifier::from(self.acting.device)],
            )
            .await[0]
            .is_some())
    }

    /// A curator hides a doc from the listing: a delegation of it to the Delisted node. It does not
    /// remove anyone's access.
    pub async fn delist(&self, doc: DocumentId) -> Result<(), DrawerError> {
        let delisted = self.role(RoleKind::Delisted)?;
        let mut batch = MembershipBatch::new();
        batch.add(identifier(delisted), doc, Power::Read);
        self.commit(self.acting.steward, batch).await.map(drop)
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
    pub async fn rotate(&mut self, removed: Identifier) -> Result<(), DrawerError> {
        let owners = self.administered(RoleKind::Owners).await?;
        let (old_managers, old_members, old_curators, meta) = (
            self.role(RoleKind::MemberManagers)?,
            self.role(RoleKind::Members)?,
            self.role(RoleKind::Curators)?,
            self.role(RoleKind::Meta)?,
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
            .add(new_curators, group(meta), Power::Read);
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
        self.commit_rewriting(batch, next).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyline_drawers::found::NewDrawer;
    use crate::keyline_drawers::found::Reserved;
    use crate::keyline_drawers::found::found_drawer;
    use crate::keyline_drawers::test_hive::Person;
    use crate::keyline_drawers::test_hive::people;
    use big_cabinet_core::drawer::node::DocKind;

    /// A drawer `founder` founds: its reference, its realm in it and the drawer opened through it.
    async fn drawer(hive: &Arc<Hive>, founder: Person) -> (DrawerRef, Realm, OpenDrawer) {
        let reserved = Reserved::new(hive);
        let realm = founder.founder(&reserved);
        let founded = found_drawer(
            hive,
            reserved,
            &realm,
            NewDrawer {
                realm_default: false,
                accepts: DocKind::everything(),
            },
            |descriptor| descriptor_doc::stage(descriptor),
        )
        .await
        .expect("the drawer is founded");
        let open = OpenDrawer::open(hive, realm, founded.reference.clone())
            .await
            .expect("the founder opens its drawer");
        (founded.reference, realm, open)
    }

    /// `person`'s realm in the drawer, and the identifier of its group, which is what admits it.
    async fn invitee(hive: &Arc<Hive>, person: Person, drawer: DrawerId) -> (Realm, Identifier) {
        let realm = person.invitee(hive, drawer).await;
        (realm, identifier(realm.group))
    }

    /// What the realm's group holds over `node`.
    async fn power(hive: &Hive, realm: &Realm, node: GroupKey) -> Option<Power> {
        hive.agent_access_on(identifier(realm.group), identifier(node))
            .await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_descriptor_reads_back_and_resolves_the_roles() {
        let (hive, who) = people(1).await;
        let (reference, realm, open) = drawer(&hive, who[0]).await;
        for role in RoleKind::FOUNDING {
            assert!(open.descriptor().role(&role).is_some(), "{role:?}");
        }
        // a descriptor that does not name the drawer it was found for is somebody else's
        let (other, other_realm, _) = drawer(&hive, who[0]).await;
        let forged = DrawerRef {
            drawer: other.drawer,
            descriptor: reference.descriptor,
        };
        assert!(matches!(
            OpenDrawer::open(&hive, other_realm, forged).await,
            Err(DrawerError::NotADescriptor)
        ));
        // a held doc with no descriptor in it (here the drawer's main inventory, which is founded
        // empty) reads as a descriptor whose content has not been delivered yet: absent, to be
        // opened again when it moves, and not somebody else's
        let undelivered = DrawerRef {
            drawer: reference.drawer,
            descriptor: open
                .descriptor()
                .inventory(big_cabinet_core::drawer::node::MAIN_INVENTORY)
                .expect("the main inventory is named")
                .clone(),
        };
        assert!(matches!(
            OpenDrawer::open(&hive, realm, undelivered).await,
            Err(DrawerError::Absent)
        ));
        drop(open);
        hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_owner_adds_a_named_inventory_that_members_read_and_nobody_names_twice() {
        let (hive, who) = people(2).await;
        let (reference, owner_realm, mut drawer) = drawer(&hive, who[0]).await;
        let (bob, bob_group) = invitee(&hive, who[1], reference.drawer).await;
        let added = drawer
            .add_inventory("sensitive")
            .await
            .expect("an owner adds one");
        assert_eq!(drawer.descriptor().inventory("sensitive"), Some(&added));
        assert!(matches!(
            drawer.add_inventory("sensitive").await,
            Err(DrawerError::InventoryExists(_))
        ));
        drawer.add_member(bob_group, Level::Read).await.unwrap();
        let inventory = Identifier::from_bytes(added.to_bytes32().unwrap()).unwrap();
        assert_eq!(
            hive.agent_access_on(bob_group, inventory).await,
            Some(Power::Read)
        );
        // the rewrite reads back from the descriptor doc
        let reopened = OpenDrawer::open(&hive, owner_realm, reference)
            .await
            .unwrap();
        assert_eq!(reopened.descriptor().inventory("sensitive"), Some(&added));
        assert!(reopened.descriptor().inventory("main").is_some());
        drop((reopened, drawer, bob));
        hive.shutdown().await;
    }

    /// The founding seam: every doc the drawer layer founds (the descriptor, the main inventory, an added
    /// one) reads back Ready at once, never Missing, and an inventory reads empty.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_doc_a_drawer_founds_reads_back_ready_and_an_inventory_reads_empty() {
        let (hive, who) = people(1).await;
        let (reference, _realm, mut drawer) = drawer(&hive, who[0]).await;
        let added = drawer.add_inventory("backup").await.unwrap();
        let main = drawer
            .descriptor()
            .inventory("main")
            .expect("founded with the drawer")
            .clone();
        for (doc, inventory) in [
            (reference.descriptor.clone(), false),
            (main, true),
            (added, true),
        ] {
            let id = crate::hive::document_id(&doc).unwrap();
            let handle = hive
                .get_doc(&id, big_hive::OpenOptions::default())
                .await
                .unwrap();
            // a doc founded with no history never becomes ready, so the wait is bounded
            tokio::time::timeout(std::time::Duration::from_secs(5), handle.ready())
                .await
                .unwrap_or_else(|_| panic!("{doc} is not ready"))
                .unwrap();
            assert_eq!(
                handle.availability().await,
                big_hive::Availability::Ready,
                "{doc}"
            );
            if inventory {
                let empty = handle
                    .read(|doc| {
                        use automerge::ReadDoc as _;
                        match doc.get(automerge::ROOT, "datums").unwrap() {
                            Some((automerge::Value::Object(automerge::ObjType::Map), datums)) => {
                                doc.keys(datums).count() == 0
                            }
                            _ => false,
                        }
                    })
                    .await
                    .unwrap();
                assert!(empty, "{doc} reads empty");
            }
        }
        drop(drawer);
        hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_owner_admits_a_relay_that_holds_the_drawer_at_relay_and_removes_it() {
        let (hive, who) = people(3).await;
        let (reference, _, open) = drawer(&hive, who[0]).await;
        let (relay, relay_group) = invitee(&hive, who[1], reference.drawer).await;
        let (bob, bob_group) = invitee(&hive, who[2], reference.drawer).await;
        let drawer_node = reference.drawer.node();
        open.add_relay(relay_group).await.unwrap();
        assert_eq!(power(&hive, &relay, drawer_node).await, Some(Power::Relay));
        // only an owner administers Relays
        open.add_member_manager(bob_group).await.unwrap();
        let as_bob = OpenDrawer::open(&hive, bob, reference.clone())
            .await
            .unwrap();
        assert!(matches!(
            as_bob.add_relay(bob_group).await,
            Err(DrawerError::Denied {
                needs: RoleKind::Relays
            })
        ));
        open.remove_relay(relay_group).await.unwrap();
        assert_eq!(power(&hive, &relay, drawer_node).await, None);
        drop((open, as_bob));
        hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn managers_add_and_remove_members_at_levels_and_plain_members_only_invite_provisionally()
    {
        let (hive, who) = people(5).await;
        let (reference, _, open) = drawer(&hive, who[0]).await;
        let drawer_id = reference.drawer;
        let (manager, manager_group) = invitee(&hive, who[1], drawer_id).await;
        let (bob, bob_group) = invitee(&hive, who[2], drawer_id).await;
        let (carol, carol_group) = invitee(&hive, who[3], drawer_id).await;
        let (dana, dana_group) = invitee(&hive, who[4], drawer_id).await;
        let drawer_node = reference.drawer.node();

        // an owner makes a member manager; only managers add people
        open.add_member_manager(manager_group).await.unwrap();
        let as_manager = OpenDrawer::open(&hive, manager, reference.clone())
            .await
            .unwrap();
        as_manager.add_member(bob_group, Level::Edit).await.unwrap();
        as_manager
            .add_member(carol_group, Level::Read)
            .await
            .unwrap();
        assert!(power(&hive, &bob, drawer_node).await >= Some(Power::Edit));
        assert_eq!(power(&hive, &carol, drawer_node).await, Some(Power::Read));

        // a plain member may not add people by default, and invites only at or below their level
        let as_bob = OpenDrawer::open(&hive, bob, reference.clone())
            .await
            .unwrap();
        assert!(matches!(
            as_bob.add_member(dana_group, Level::Read).await,
            Err(DrawerError::Denied {
                needs: RoleKind::Members
            })
        ));
        let as_carol = OpenDrawer::open(&hive, carol, reference.clone())
            .await
            .unwrap();
        assert!(matches!(
            as_carol.invite_provisionally(dana_group, Level::Edit).await,
            Err(DrawerError::Denied { .. })
        ));
        as_bob
            .invite_provisionally(dana_group, Level::Read)
            .await
            .unwrap();
        assert_eq!(power(&hive, &dana, drawer_node).await, Some(Power::Read));

        // a level change is one batch; removal is one certificate and keeps survivors
        as_manager
            .set_level(carol_group, Level::Edit)
            .await
            .unwrap();
        assert!(power(&hive, &carol, drawer_node).await >= Some(Power::Edit));
        as_manager.remove_member(carol_group).await.unwrap();
        assert_eq!(power(&hive, &carol, drawer_node).await, None);
        assert!(power(&hive, &bob, drawer_node).await >= Some(Power::Edit));
        drop((open, as_manager, as_bob, as_carol));
        hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn removing_a_member_manager_rotates_the_classes_and_keeps_the_survivors() {
        let (hive, who) = people(4).await;
        let (reference, _, mut open) = drawer(&hive, who[0]).await;
        let drawer_id = reference.drawer;
        let (alice, alice_group) = invitee(&hive, who[1], drawer_id).await;
        let (frank, frank_group) = invitee(&hive, who[2], drawer_id).await;
        let (bob, bob_group) = invitee(&hive, who[3], drawer_id).await;
        open.add_member_manager(alice_group).await.unwrap();
        open.add_member_manager(frank_group).await.unwrap();
        let as_alice = OpenDrawer::open(&hive, alice, reference.clone())
            .await
            .unwrap();
        as_alice.add_member(bob_group, Level::Edit).await.unwrap();
        let old_members = open.descriptor().role(&RoleKind::Members).unwrap();

        open.rotate(frank_group).await.unwrap();

        let rotated = OpenDrawer::open(&hive, open.acting, reference.clone())
            .await
            .unwrap();
        let new_members = rotated.descriptor().role(&RoleKind::Members).unwrap();
        assert_ne!(
            new_members, old_members,
            "the descriptor names the new generation"
        );
        assert!(power(&hive, &bob, reference.drawer.node()).await >= Some(Power::Edit));
        assert_eq!(
            power(&hive, &alice, new_members).await,
            Some(Power::Admin),
            "Alice still manages"
        );
        assert_eq!(
            power(&hive, &frank, new_members).await,
            None,
            "Frank is out of the new Members"
        );
        let new_managers = rotated
            .descriptor()
            .role(&RoleKind::MemberManagers)
            .unwrap();
        assert_eq!(power(&hive, &frank, new_managers).await, None);
        // the ex-manager reads no metadata any more, so cannot even open the drawer
        assert!(
            OpenDrawer::open(&hive, frank, reference.clone())
                .await
                .is_err()
        );
        // and what he still administers reaches nothing live: revoking Bob from the new Members is
        // refused
        let mut attempt = MembershipBatch::new();
        attempt.revoke(bob_group, group(new_members), true);
        let mut plan = Plan::<_, Infallible>::new(&hive);
        plan.memberships(frank.steward, attempt);
        assert!(hive.write_docs(plan).await.is_err());
        assert!(power(&hive, &bob, reference.drawer.node()).await >= Some(Power::Edit));
        drop((open, as_alice, rotated));
        hive.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_parent_is_included_in_a_child_and_cut_by_the_child_alone() {
        let (hive, who) = people(3).await;
        let (parent, _, parent_open) = drawer(&hive, who[0]).await;
        let (bob, bob_group) = invitee(&hive, who[2], parent.drawer).await;
        parent_open
            .add_member(bob_group, Level::Edit)
            .await
            .unwrap();
        let (child, child_realm, mut child_open) = drawer(&hive, who[1]).await;

        // direct inclusion rides the includer's standing; a level above theirs is not theirs to give
        child_open
            .include(parent.drawer, Level::Edit, false)
            .await
            .unwrap();
        assert!(power(&hive, &bob, child.drawer.node()).await >= Some(Power::Edit));
        child_open.cut(parent.drawer, false).await.unwrap();
        assert_eq!(power(&hive, &bob, child.drawer.node()).await, None);

        // through Links: the child's managers include and cut, the parent cannot
        child_open.add_links_role().await.unwrap();
        child_open
            .include(parent.drawer, Level::Read, true)
            .await
            .unwrap();
        assert_eq!(
            power(&hive, &bob, child.drawer.node()).await,
            Some(Power::Read)
        );
        let as_parent_owner = OpenDrawer::open(&hive, child_realm, child.clone())
            .await
            .unwrap();
        assert!(
            as_parent_owner
                .descriptor()
                .role(&RoleKind::Links)
                .is_some()
        );
        child_open.cut(parent.drawer, true).await.unwrap();
        assert_eq!(power(&hive, &bob, child.drawer.node()).await, None);
        drop((parent_open, child_open, as_parent_owner));
        hive.shutdown().await;
    }
}
