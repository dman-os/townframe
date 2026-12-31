//! Founding a drawer on Keyline (ADR 073): every node, every role membership and the descriptor,
//! as ONE `big_hive` plan, and finding the descriptor of a drawer later.
//!
//! # The nodes and who holds them
//!
//! ```text
//! Drawer ──edit──▶ Owners (root role, append-only) ◀──admin── the founder
//!                    │ admin ▶ MemberManagers ──admin──▶ Members, Curators
//!                    │ admin ▶ Relays
//!                    ├ edit ▶ Meta ◀── Members, Curators, Relays (read)
//!                    └ edit ▶ Sensitive ◀── Members, Curators (read), never Relays
//! Shared, Delisted: empty nodes rooted in the Drawer (edit, read)
//! Members, Curators ──edit──▶ Drawer      Relays ──relay──▶ Drawer
//! Descriptor, Member list, Roster ──edit──▶ Meta    Drawer ──relay──▶ Descriptor (discovery edge)
//! Curators ──edit──▶ Roster (revocable on rotation)
//! Sensitive metadata ──edit──▶ Sensitive
//! MemberManagers ──edit──▶ Member list, Sensitive metadata (revocable on rotation)
//! ```
//!
//! Every edge a node holds from the moment it exists is a **root edge**, signed with the node's own
//! key inside its founding (`Roots::Explicit`), and so cannot be revoked by anyone: Owners is
//! founded with the founder as its Admin, the Drawer with Owners at Edit, and so on up the table
//! above. The memberships that are not roots (Members and Curators into the Drawer, Members,
//! Curators and Relays into Meta, Members and Curators into Sensitive) are signed by the founder,
//! an Admin of Owners, in the same batch, as is Curators' Edit grant on the roster.
//! Curators read Meta (unlike the ADR's first drawing, where
//! only Members did) so that a curator can open the descriptor without also being a member, and
//! read Sensitive for the same reason.
//!
//! The founder's realm proxy group is the Admin member of Owners. Its steward signs the
//! founding batch; the device signs the first record in the manager-written member list.
//!
//! # One plan, under reserved identities
//!
//! The descriptor's role map holds the keys of the nodes it describes, and its content is its
//! first history, fixed when the plan is built. Every group and the descriptor doc are therefore
//! founded under identities reserved up front ([`Hive::reserve_group`], [`Hive::reserve_doc`]): the
//! descriptor is built from them, and one plan founds the nodes, the memberships and the descriptor
//! together, all or nothing. The drawer exists exactly when that plan committed, and the descriptor
//! doc is its id's witness ([`DrawerRef`]). A plan that fails before its commit leaves the
//! reservations holding their keys, so founding again under the same identities is safe.
//!
//! # The reverse edge
//!
//! ADR 073 section 5 draws the edge as issued by the Drawer node (`Drawer → Descriptor`, Relay). A
//! node signs only root edges, inside its own founding, and keyhive refuses a root audience that
//! is not founded before it: a batch founds groups first and documents after, so the Drawer node
//! cannot name the descriptor doc. The edge is added as a membership of the Drawer node signed by
//! the founder, an Admin of Owners, which the batch runs after the descriptor is founded. It
//! conveys only ciphertext and puts the descriptor in the Drawer's closure, so
//! [`descriptor_by_edge`] finds it from the drawer id alone when a node holds no [`DrawerRef`]. Any
//! reader of the drawer can sign an edge like it, so only one signed by an Admin of Owners counts. The
//! difference from the ADR: it rides the founder's standing and lapses if the founder leaves
//! Owners, where a root edge would not. That is acceptable for a fallback; the primary path is the
//! [`DrawerRef`], which costs nothing. Reading the edge costs every membership certificate of the
//! Drawer node.

use std::convert::Infallible;
use std::sync::Arc;

use automerge::Automerge;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerRoster;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::InventoryEntry;
use big_cabinet_core::drawer::node::MAIN_INVENTORY;
use big_cabinet_core::drawer::node::RoleEntry;
use big_cabinet_core::drawer::node::RoleKind;
use big_hive::DocReservation;
use big_hive::GroupRef;
use big_hive::GroupReservation;
use big_hive::Known;
use big_hive::MembershipBatch;
use big_hive::Plan;
use big_hive::Principal;
use big_hive::Roots;
use big_hive::coordinator::PlanError;
use keyhive_core::principal::group::id::GroupId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::realm::Realm;
use crate::hive::Founding;
use crate::hive::Hive;

/// What a new drawer is founded as.
#[derive(Debug, Clone)]
pub struct NewDrawer {
    /// The realm's default drawer, the one loose docs go to.
    pub realm_default: bool,
    /// The kinds of doc it takes ([`DocKind::everything`] unless the drawer is narrower).
    pub accepts: Vec<DocKind>,
}

/// A drawer that was founded.
#[derive(Debug, Clone)]
pub struct FoundedDrawer {
    pub reference: DrawerRef,
    /// Every role node the drawer was founded with, in [`RoleKind::FOUNDING`] order.
    pub roles: Vec<(RoleKind, GroupKey)>,
}

#[derive(Debug, thiserror::Error)]
pub enum FoundError<E: std::fmt::Debug> {
    /// The plan did not commit; nothing of the drawer was stored.
    #[error("the hive did not commit the plan founding the drawer: {0:?}")]
    Plan(PlanError<sqlite_rs::SqlError, sqlite_rs::SqlError>),
    /// The caller could not build the descriptor's content.
    #[error("the descriptor's content could not be built: {0:?}")]
    Content(E),
    #[error("the founder's member record could not be signed: {0}")]
    MemberList(String),
    #[error("the roster marker could not be signed: {0}")]
    Roster(String),
    #[error("the descriptor's content cannot be stored as commits")]
    Unstorable,
}

pub fn key(group: GroupId) -> GroupKey {
    GroupKey(Identifier::from(group).to_bytes())
}

/// The identities a new drawer is founded under, reserved before its plan: the drawer's id and its
/// founder's realm proxy group are known first, so the founder's realm (its steward and device
/// keys, kept in the keyring by drawer id) can be made before the plan that founds the drawer.
pub struct Reserved {
    proxy: GroupReservation,
    drawer: GroupReservation,
    roles: [GroupReservation; 10],
    descriptor: DocReservation,
    manager_meta_doc: DocReservation,
    member_list: DocReservation,
    roster: DocReservation,
    sensitive_meta_doc: DocReservation,
    main_inventory: DocReservation,
    journaled: bool,
}

impl Reserved {
    pub fn new(hive: &Hive) -> Self {
        Self {
            proxy: hive.reserve_group(),
            drawer: hive.reserve_group(),
            roles: std::array::from_fn(|_| hive.reserve_group()),
            descriptor: hive.reserve_doc(),
            manager_meta_doc: hive.reserve_doc(),
            member_list: hive.reserve_doc(),
            roster: hive.reserve_doc(),
            sensitive_meta_doc: hive.reserve_doc(),
            main_inventory: hive.reserve_doc(),
            journaled: false,
        }
    }

    /// A host-managed founding must be recoverable from before the first
    /// keyring write. Low-level founders supply and retain their own keys.
    pub(super) async fn record(
        mut self,
        db: &sqlite_rs::Database,
    ) -> Result<Self, sqlite_rs::SqlError> {
        super::followed::sqlite::begin_local_founding(db, self.drawer().node().0.to_vec()).await?;
        self.journaled = true;
        Ok(self)
    }

    /// The drawer the plan will found.
    pub fn drawer(&self) -> DrawerId {
        DrawerId::new(key(self.drawer.id()))
    }

    /// The descriptor doc the plan will found.
    pub fn descriptor(&self) -> DocId {
        crate::hive::doc_id(self.descriptor.id())
    }

    /// The manager-only metadata doc the plan will found.
    pub fn manager_meta(&self) -> DocId {
        crate::hive::doc_id(self.manager_meta_doc.id())
    }

    /// The founder's realm proxy group the plan will found.
    pub fn proxy(&self) -> GroupKey {
        key(self.proxy.id())
    }

    /// The descriptor of the drawer founded under these identities, naming each of them.
    fn describe(&self, new: NewDrawer) -> DrawerDescriptor {
        let [
            owners,
            meta,
            manager_meta,
            sensitive,
            member_managers,
            members,
            curators,
            relays,
            shared,
            delisted,
        ] = &self.roles;
        let roles: Vec<RoleEntry> = [
            (RoleKind::Owners, owners),
            (RoleKind::MemberManagers, member_managers),
            (RoleKind::Members, members),
            (RoleKind::Curators, curators),
            (RoleKind::Relays, relays),
            (RoleKind::Meta, meta),
            (RoleKind::ManagerMeta, manager_meta),
            (RoleKind::Sensitive, sensitive),
            (RoleKind::Shared, shared),
            (RoleKind::Delisted, delisted),
        ]
        .into_iter()
        .map(|(role, reservation)| RoleEntry {
            role,
            node: key(reservation.id()),
            extra: Default::default(),
        })
        .collect();
        debug_assert_eq!(
            roles.iter().map(|entry| &entry.role).collect::<Vec<_>>(),
            RoleKind::FOUNDING.iter().collect::<Vec<_>>()
        );
        DrawerDescriptor {
            drawer: self.drawer().node(),
            roles,
            accepts: new.accepts,
            realm_default: new.realm_default,
            manager_meta: crate::hive::doc_id(self.manager_meta_doc.id()),
            member_list: crate::hive::doc_id(self.member_list.id()),
            roster: Some(crate::hive::doc_id(self.roster.id())),
            sensitive_meta: Some(crate::hive::doc_id(self.sensitive_meta_doc.id())),
            inventories: vec![InventoryEntry {
                name: MAIN_INVENTORY.into(),
                doc: crate::hive::doc_id(self.main_inventory.id()),
                extra: Default::default(),
            }],
            extra: Default::default(),
        }
    }
}

/// Found a drawer, with `founder` as its first owner: the founder's realm proxy group `G`
/// (`founder.group`, founded here under [`Reserved::proxy`], its steward its root Admin and its
/// device an Edit member) is the root Admin of Owners, so the owner seat names the group, never a
/// key of a device. The plan is signed by the steward: founding is an admin act.
///
/// `content` builds the descriptor doc's first history from the descriptor it must state: staging
/// a signed datum is the caller's (the service layer holds the capability that signs), and this
/// layer only decides what the descriptor says and where it is rooted.
pub async fn found_drawer<E: std::fmt::Debug>(
    hive: &Arc<Hive>,
    reserved: Reserved,
    founder: &Realm,
    new: NewDrawer,
    content: impl FnOnce(&DrawerDescriptor) -> Result<Automerge, E>,
) -> Result<FoundedDrawer, FoundError<E>> {
    assert_eq!(
        founder.drawer,
        reserved.drawer(),
        "the founder's realm is in the drawer founded"
    );
    assert_eq!(
        founder.group,
        reserved.proxy(),
        "the founder's realm group is the one reserved"
    );
    let descriptor = reserved.describe(new);
    let by = founder.steward;
    let first_history = content(&descriptor).map_err(FoundError::Content)?;
    let FoundingBatch {
        batch,
        owners_ref,
        meta_ref,
        manager_meta_ref,
        sensitive_ref,
    } = build_founding_batch(founder, &reserved);
    let Reserved {
        descriptor: descriptor_doc,
        manager_meta_doc,
        member_list,
        roster,
        sensitive_meta_doc,
        main_inventory,
        ..
    } = reserved;
    let founder_history = super::signed::stage(
        hive,
        founder.device,
        &descriptor.member_list,
        vec![super::members::founder_entry(founder.group)],
    )
    .await
    .map_err(FoundError::MemberList)?;
    // Seed one shared datums map before curators can independently add entries.
    let roster_history = super::signed::stage(
        hive,
        founder.device,
        descriptor
            .roster
            .as_ref()
            .expect("founding reserves a roster"),
        vec![(
            DatumKey::from_text(DrawerRoster::ID, "main").expect("a valid roster slot"),
            serde_json::to_value(DrawerRoster::inline()).expect("a roster marker serializes"),
        )],
    )
    .await
    .map_err(FoundError::Roster)?;
    let mut plan = Plan::<_, sqlite_rs::SqlError>::new(hive);
    if reserved.journaled {
        // A submitted plan can outlive its caller. Recovery takes the same
        // SQL writer to retire unfinished reservations. Only one can win.
        let drawer = founder.drawer;
        let root = descriptor
            .roster
            .clone()
            .expect("founding reserves a roster");
        plan.with_rows(move |tx| {
            let root = root.clone();
            Box::pin(async move {
                let changed =
                    super::followed::sqlite::commit_local_founding(tx, drawer.node().0.to_vec())
                        .await?;
                if changed.rows_affected != 1 {
                    return Err(sqlite_rs::SqlError::NoRows);
                }
                // The drawer lists what is added to it from the first write on. The follower keeps
                // the selection from here, as the drawer's roster grows shards.
                crate::index::datum_set::put_roster_doc(tx, drawer, &root).await
            })
        });
    }
    plan.memberships(by, batch);
    // Every metadata reader sees the docs rooted in Meta at Read; relays do not see the one in
    // Sensitive. Meta and Sensitive are pure read-audience groups so nobody holds Edit through
    // them. The steward administers Owners, so Owners is also an Edit root to start each history.
    // Per-document writer roles (Managers on member_list, Curators on roster/sensitive_meta,
    // Members+Curators on inventories) are revocable grants replaced during rotation.
    for (reservation, node, history) in [
        (&descriptor_doc, meta_ref, first_history),
        (&member_list, meta_ref, founder_history),
        (&roster, meta_ref, roster_history),
        (&main_inventory, meta_ref, crate::hive::seeded_history()),
        (
            &sensitive_meta_doc,
            sensitive_ref,
            crate::hive::seeded_history(),
        ),
    ] {
        plan.found(
            by,
            Founding::new()
                .rooted(vec![
                    (Principal::Founded(node), Power::Read),
                    (Principal::Founded(owners_ref), Power::Edit),
                ])
                .with_history(history)
                .reserved(reservation)
                .into_new_doc(),
        )
        .map_err(|_| FoundError::Unstorable)?;
    }
    // ManagerMeta stays separate: the descriptor names the doc for followers,
    // but members and relays must not learn invite counts or targets.
    plan.found(
        by,
        Founding::new()
            .rooted(vec![
                (Principal::Founded(manager_meta_ref), Power::Edit),
                (Principal::Founded(owners_ref), Power::Edit),
            ])
            .reserved(&manager_meta_doc)
            .into_new_doc(),
    )
    .map_err(|_| FoundError::Unstorable)?;
    hive.write_docs(plan).await.map_err(FoundError::Plan)?;

    Ok(FoundedDrawer {
        reference: DrawerRef {
            drawer: DrawerId::new(descriptor.drawer),
            descriptor: crate::hive::doc_id(descriptor_doc.id()),
        },
        roles: descriptor
            .roles
            .into_iter()
            .map(|entry| (entry.role, entry.node))
            .collect(),
    })
}

struct FoundingBatch {
    batch: MembershipBatch,
    owners_ref: GroupRef,
    meta_ref: GroupRef,
    manager_meta_ref: GroupRef,
    sensitive_ref: GroupRef,
}

fn build_founding_batch(founder: &Realm, reserved: &Reserved) -> FoundingBatch {
    let Reserved {
        proxy,
        drawer,
        roles:
            [
                owners,
                meta,
                manager_meta,
                sensitive,
                member_managers,
                members,
                curators,
                relays,
                shared,
                delisted,
            ],
        descriptor,
        member_list,
        roster,
        main_inventory,
        sensitive_meta_doc,
        ..
    } = reserved;
    let descriptor_doc = descriptor.id();
    let member_list = member_list.id();
    let roster = roster.id();
    let main_inventory = main_inventory.id();
    let sensitive_meta = sensitive_meta_doc.id();
    let mut batch = MembershipBatch::new();
    let admins = |who| Roots::Explicit(vec![(Principal::Founded(who), Power::Admin)]);
    // the founder's realm proxy group: its steward is its root Admin (and signs this plan), its
    // device an Edit member, so the device acts alone up to Edit and a lost device revokes nothing
    let proxy_ref = batch.found_group(
        Roots::Explicit(vec![(Principal::Id(founder.steward.into()), Power::Admin)]),
        Some(proxy),
    );
    batch.add(founder.device, proxy_ref, Power::Edit);
    // the group, not a key, is the root audience of Owners at Admin: the owner seat
    let owners_ref = batch.found_group(admins(proxy_ref), Some(owners));
    let meta_ref = batch.found_group(
        Roots::Explicit(vec![(Principal::Founded(owners_ref), Power::Edit)]),
        Some(meta),
    );
    let manager_meta_ref = batch.found_group(
        Roots::Explicit(vec![(Principal::Founded(owners_ref), Power::Edit)]),
        Some(manager_meta),
    );
    let sensitive_ref = batch.found_group(
        Roots::Explicit(vec![(Principal::Founded(owners_ref), Power::Edit)]),
        Some(sensitive),
    );
    let managers_ref = batch.found_group(admins(owners_ref), Some(member_managers));
    let members_ref = batch.found_group(admins(managers_ref), Some(members));
    let curators_ref = batch.found_group(admins(managers_ref), Some(curators));
    let relays_ref = batch.found_group(admins(owners_ref), Some(relays));
    let drawer_ref = batch.found_group(
        Roots::Explicit(vec![(Principal::Founded(owners_ref), Power::Edit)]),
        Some(drawer),
    );
    // Shared and Delisted are founded with the drawer, not on first use: only an owner may write
    // the descriptor that names them, and a plain member adding a shared doc is not one. Both
    // are empty nodes; the Drawer node is Shared's root audience at Edit (everyone in the drawer
    // reaches what is supplied into it), and nobody administers either.
    batch.found_group(
        Roots::Explicit(vec![(Principal::Founded(drawer_ref), Power::Edit)]),
        Some(shared),
    );
    batch.found_group(
        Roots::Explicit(vec![(Principal::Founded(drawer_ref), Power::Read)]),
        Some(delisted),
    );
    batch
        .add(managers_ref, manager_meta_ref, Power::Edit)
        .add(managers_ref, member_list, Power::Edit)
        .add(curators_ref, sensitive_meta, Power::Edit)
        .add(curators_ref, roster, Power::Edit)
        // Members holds Edit on inventories so Edit-level members can pin blobs they embed;
        // Read-level memberships attenuate down to Read automatically.
        .add(members_ref, main_inventory, Power::Edit)
        .add(curators_ref, main_inventory, Power::Edit)
        .add(curators_ref, drawer_ref, Power::Edit)
        .add(members_ref, drawer_ref, Power::Edit)
        .add(members_ref, meta_ref, Power::Read)
        .add(curators_ref, meta_ref, Power::Read)
        // Relays get no edge here, so nothing rooted in Sensitive reaches them by any path
        .add(members_ref, sensitive_ref, Power::Read)
        .add(curators_ref, sensitive_ref, Power::Read)
        // a relay joins its role at Read: the role's own supply caps content at Relay, and a
        // Relay-level membership would cap the metadata at Relay too
        .add(relays_ref, drawer_ref, Power::Relay)
        .add(relays_ref, meta_ref, Power::Read)
        // the discovery edge, after the descriptor is founded
        .add(descriptor_doc, drawer_ref, Power::Relay);
    FoundingBatch {
        batch,
        owners_ref,
        meta_ref,
        manager_meta_ref,
        sensitive_ref,
    }
}

/// Found the realm proxy group of a person admitted to a drawer they did not found: `realm.group`,
/// under `reservation`, with the steward its root Admin and the device an Edit member, signed by
/// the steward. Their admission then names this group, never a device. The group stands alone
/// until a member manager of the drawer admits it.
pub async fn found_proxy(
    hive: &Arc<Hive>,
    reservation: GroupReservation,
    realm: &Realm,
) -> Result<(), PlanError<Infallible, Infallible>> {
    assert_eq!(
        realm.group,
        key(reservation.id()),
        "the realm's group is the one reserved"
    );
    found_proxy_keys(hive, reservation, realm.steward, realm.device).await
}

/// Found a realm proxy group from its steward and device individuals before a target drawer id is
/// bound to it (used for unbound invite bid proxies `G''` and bound admissions alike).
pub async fn found_proxy_keys(
    hive: &Arc<Hive>,
    reservation: GroupReservation,
    steward: keyhive_core::principal::individual::id::IndividualId,
    device: keyhive_core::principal::individual::id::IndividualId,
) -> Result<(), PlanError<Infallible, Infallible>> {
    let mut plan = Plan::<_, Infallible>::new(hive);
    plan.memberships(steward, proxy_membership(&reservation, steward, device));
    hive.write_docs(plan).await.map(drop)
}

/// Hosting adds a conditional binding row to this same membership transaction.
pub(super) fn proxy_membership(
    reservation: &GroupReservation,
    steward: keyhive_core::principal::individual::id::IndividualId,
    device: keyhive_core::principal::individual::id::IndividualId,
) -> MembershipBatch {
    let mut batch = MembershipBatch::new();
    let proxy = batch.found_group(
        Roots::Explicit(vec![(Principal::Id(steward.into()), Power::Admin)]),
        Some(reservation),
    );
    batch.add(device, proxy, Power::Edit);
    batch
}

/// What the owners of `drawer` name as its descriptor: the audiences the Drawer node is delegated to
/// at Relay by an Admin of its Owners, whether or not this node knows yet what each one is.
///
/// Everybody who stands over the drawer can sign such an edge, down to somebody who only reads it,
/// so the edge alone would let any of them name a document of their own that states this drawer. The
/// Owners role is taken from the Drawer's root edge, which only the Drawer's own key can sign.
pub(super) async fn descriptor_edges(hive: &Hive, drawer: Identifier) -> Vec<Identifier> {
    let mut about = hive.delegations_about(&[drawer]).await;
    let edges = about.remove(&drawer).unwrap_or_default();
    let Some(owners) = edges.iter().find(|edge| edge.issuer == drawer) else {
        return Vec::new();
    };
    let named: Vec<_> = edges
        .iter()
        .filter(|edge| edge.conveys == Some(Power::Relay))
        .collect();
    let issuers: Vec<_> = named.iter().map(|edge| edge.issuer).collect();
    let standing = hive.standing(owners.audience, &issuers).await;
    named
        .into_iter()
        .zip(standing)
        .filter(|(_, issuer)| *issuer == Some(Power::Admin))
        .map(|(edge, _)| edge.audience)
        .collect()
}

/// The descriptor of `drawer` when nothing tells where it is: the doc its owners delegate the Drawer
/// node to at Relay (the reverse edge written at founding, [`descriptor_edges`]). The only doc among
/// those; every other one is a role.
///
/// `None` if the hive knows no such edge: the drawer was not founded on this layout, or its
/// certificates have not reached this node yet. A node that holds the drawer's [`DrawerRef`]
/// never asks.
pub async fn descriptor_by_edge(hive: &Hive, drawer: DrawerId) -> Option<DocId> {
    let node = Identifier::from_bytes(drawer.node().0).ok()?;
    for named in descriptor_edges(hive, node).await {
        if hive.known_as(named).await == Some(Known::Document) {
            return Some(DocId::new(named.to_bytes()));
        }
    }
    None
}

#[cfg(test)]
#[path = "found_tests.rs"]
mod tests;

/// Stage 1 probe of the realm proxy design (docs/scratch/realm-proxies-design.md): S is the steward
/// (root Admin of G), D a device (Edit member of G), Owners' root Admin is G, the Drawer node is an Edit
/// member of Owners. Which root sets let D, alone, found a doc?
#[cfg(test)]
mod realm_probe {
    use big_hive::NewDoc;
    use keyhive_core::principal::individual::id::IndividualId;

    use super::*;
    use crate::keyline_drawers::test_hive::hive;

    #[tokio::test(flavor = "multi_thread")]
    async fn which_roots_let_a_device_start_a_docs_history() {
        let (hive, who) = hive(&[1, 2, 3]).await;
        let [s, d, d2] = [who[0], who[1], who[2]];
        let [g, owners, drawer, starters] = std::array::from_fn(|_| hive.reserve_group());
        let mut batch = MembershipBatch::new();
        let g_ref = batch.found_group(Roots::Admins(Vec::new()), Some(&g));
        let owners_ref = batch.found_group(
            Roots::Explicit(vec![(Principal::Founded(g_ref), Power::Admin)]),
            Some(&owners),
        );
        batch.found_group(
            Roots::Explicit(vec![(Principal::Founded(owners_ref), Power::Edit)]),
            Some(&drawer),
        );
        let starters_ref = batch.found_group(Roots::Admins(Vec::new()), Some(&starters));
        batch.add(d, g_ref, Power::Edit).add(d2, g_ref, Power::Edit);
        batch
            .add(d, starters_ref, Power::Admin)
            .add(d2, starters_ref, Power::Admin);
        let mut plan = Plan::<_, Infallible>::new(&hive);
        plan.memberships(s, batch);
        hive.write_docs(plan)
            .await
            .expect("S founds the realm and the drawer");

        let access = async |agent: IndividualId, node: Identifier| {
            hive.agent_access_on(Identifier::from(agent), node).await
        };
        let (g_id, owners_id, drawer_id) = (
            Identifier::from(g.id()),
            Identifier::from(owners.id()),
            Identifier::from(drawer.id()),
        );
        eprintln!(
            "PROBE standing S: G={:?} Owners={:?} Drawer={:?}",
            access(s, g_id).await,
            access(s, owners_id).await,
            access(s, drawer_id).await
        );
        eprintln!(
            "PROBE standing D: G={:?} Owners={:?} Drawer={:?}",
            access(d, g_id).await,
            access(d, owners_id).await,
            access(d, drawer_id).await
        );

        let drawer_p = Principal::Id(drawer_id);
        let g_p = Principal::Id(g_id);
        let owners_p = Principal::Id(owners_id);
        let starters_id = Identifier::from(starters.id());
        let starters_p = Principal::Id(starters_id);
        eprintln!(
            "PROBE standing D over Starters={:?}, S over Starters={:?}",
            access(d, starters_id).await,
            access(s, starters_id).await
        );
        let cases: Vec<(&str, Vec<(Principal, Power)>)> = vec![
            ("roots=[Drawer Edit]", vec![(drawer_p, Power::Edit)]),
            ("roots=[G Edit]", vec![(g_p, Power::Edit)]),
            (
                "roots=[Drawer Edit, G Edit]",
                vec![(drawer_p, Power::Edit), (g_p, Power::Edit)],
            ),
            (
                "roots=[Drawer Edit, Owners Edit]",
                vec![(drawer_p, Power::Edit), (owners_p, Power::Edit)],
            ),
            (
                "roots=[Drawer Edit, G Read]",
                vec![(drawer_p, Power::Edit), (g_p, Power::Read)],
            ),
            (
                "roots=[Drawer Edit, Starters Relay]",
                vec![(drawer_p, Power::Edit), (starters_p, Power::Relay)],
            ),
            (
                "roots=[Drawer Edit, Starters Read]",
                vec![(drawer_p, Power::Edit), (starters_p, Power::Read)],
            ),
            (
                "roots=[Drawer Edit, D Admin] (rejected design)",
                vec![
                    (drawer_p, Power::Edit),
                    (Principal::Id(Identifier::from(d)), Power::Admin),
                ],
            ),
        ];
        for (name, roots) in cases {
            let outcome = hive
                .create_doc(
                    d,
                    NewDoc {
                        parents: Vec::new(),
                        roots: Some(roots),
                        content: None,
                        reservation: None,
                    },
                )
                .await;
            eprintln!("PROBE D founds with {name}: {outcome:?}");
            if let Ok(doc) = outcome {
                let doc = Identifier::from(doc);
                eprintln!(
                    "PROBE   standing over the doc: D={:?} D2={:?} S={:?} G={:?} Starters={:?}",
                    access(d, doc).await,
                    access(d2, doc).await,
                    access(s, doc).await,
                    hive.agent_access_on(g_id, doc).await,
                    hive.agent_access_on(starters_id, doc).await
                );
            }
        }
        // and S, for reference
        let outcome = hive
            .create_doc(
                s,
                NewDoc {
                    parents: Vec::new(),
                    roots: Some(vec![(drawer_p, Power::Edit)]),
                    content: None,
                    reservation: None,
                },
            )
            .await;
        eprintln!("PROBE S founds with roots=[Drawer Edit]: {outcome:?}");
        hive.shutdown().await;
    }
}
