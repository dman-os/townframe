//! Founding a drawer on Keyline (ADR 073): every node, every role membership and the descriptor,
//! as `big_hive` plans, and finding the descriptor of a drawer later.
//!
//! # The nodes and who holds them
//!
//! ```text
//! Drawer ──edit──▶ Owners (root role, append-only) ◀──admin── the founder
//!                    │ admin ▶ MemberManagers ──admin──▶ Members, Curators
//!                    │ admin ▶ Relays
//!                    └ edit ▶ Meta ◀── Members (read), Relays (read)
//! Members, Curators ──edit──▶ Drawer      Relays ──relay──▶ Drawer
//! Descriptor ──edit──▶ Meta               Drawer ──relay──▶ Descriptor (discovery edge)
//! ```
//!
//! Every edge a node holds from the moment it exists is a **root edge**, signed with the node's own
//! key inside its founding (`Roots::Explicit`), and so cannot be revoked by anyone: Owners is
//! founded with the founder as its Admin, the Drawer with Owners at Edit, and so on up the table
//! above. The memberships that are not roots (Members and Curators into the Drawer, Members and
//! Relays into Meta) are signed by the founder, an Admin of Owners, in the same batch.
//!
//! The founder is one individual today. Once realm proxy groups exist, it is the creator's realm
//! proxy group that is the Admin member of Owners; `by` is then that realm's device individual and
//! nothing else here changes.
//!
//! # Two plans, because the descriptor names nodes the first one founds
//!
//! The descriptor's role map holds the keys of the nodes it describes, and a founded group's key
//! exists only once the plan that founds it has run (a document's identity can be reserved up front,
//! a group's cannot: [`MembershipBatch::found_group`] answers a [`GroupRef`], resolved after the
//! commit). The descriptor's content is its first history, fixed when the plan is built, so the
//! descriptor cannot be founded in the plan that founds the roles it lists.
//!
//! So the drawer is founded in two plans, ordered so that no state between them is a drawer:
//!
//! 1. **The nodes**: one plan, one membership batch: every group, every root edge, every
//!    membership. All or nothing. Until the second plan, no one holds the Drawer's key beside the
//!    founder and nothing names it, so a crash here leaves unreferenced groups and nothing a peer
//!    or a listing can mistake for a drawer.
//! 2. **The descriptor**: one plan founding the descriptor doc, rooted in Meta, with the role map
//!    built from plan 1's answer. The drawer exists once this commits, and the descriptor doc is
//!    its id's witness ([`DrawerRef`]).
//!
//! When `big_hive` can reserve a group's key as it can a document's, the two plans become one and
//! this is the only place that changes. (Ask for it from automata: group reservations.)
//!
//! # The reverse edge
//!
//! ADR 073 section 5 draws the edge as issued by the Drawer node (`Drawer → Descriptor`, Relay). A
//! node signs only root edges, inside its own founding, and keyhive refuses a root audience it
//! does not know: the descriptor does not exist when the Drawer is founded (it needs the Drawer's
//! key), so the edge cannot be a root. The second plan adds it as a membership of the Drawer node
//! signed by the founder, an Admin of Owners, in the same plan that founds the descriptor. It
//! conveys only ciphertext and puts the descriptor in the Drawer's closure, so
//! [`descriptor_by_edge`] finds it from the drawer id alone when a node holds no [`DrawerRef`]. The
//! difference from the ADR: it rides the founder's standing and lapses if the founder leaves
//! Owners, where a root edge would not. That is acceptable for a fallback; the primary path is the
//! [`DrawerRef`], which costs nothing. Reading the edge costs every membership certificate of the
//! Drawer node.

use std::convert::Infallible;
use std::sync::Arc;

use automerge::Automerge;
use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::RoleEntry;
use big_cabinet_core::drawer::node::RoleKind;
use big_hive::Known;
use big_hive::MembershipBatch;
use big_hive::NewDoc;
use big_hive::Plan;
use big_hive::coordinator::PlanError;
use big_hive::Principal;
use big_hive::Reach;
use big_hive::Roots;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use crate::hive::Hive;

/// What a new drawer is founded as.
#[derive(Debug, Clone)]
pub(crate) struct NewDrawer {
    /// The realm's default drawer, the one loose docs go to.
    pub realm_default: bool,
    /// The kinds of doc it takes ([`DocKind::everything`] unless the drawer is narrower).
    pub accepts: Vec<DocKind>,
}

/// A drawer that was founded.
#[derive(Debug, Clone)]
pub(crate) struct FoundedDrawer {
    pub reference: DrawerRef,
    /// Every role node the drawer was founded with, in [`RoleKind::FOUNDING`] order.
    pub roles: Vec<(RoleKind, GroupKey)>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum FoundError<E> {
    /// The plan of the nodes or the plan of the descriptor did not commit; nothing of that plan
    /// was stored.
    #[error("the hive did not commit the plan founding the drawer's {stage:?}: {error:?}")]
    Plan {
        stage: Stage,
        error: PlanError<Infallible, Infallible>,
    },
    /// The caller could not build the descriptor's content.
    #[error("the descriptor's content could not be built")]
    Content(#[source] E),
    #[error("the descriptor's content cannot be stored as commits")]
    Unstorable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    Nodes,
    Descriptor,
}

fn key(group: GroupId) -> GroupKey {
    GroupKey(Identifier::from(group).to_bytes())
}

/// Found a drawer as `by`. `content` builds the descriptor doc's first history from the descriptor
/// it must state: staging a signed datum is the caller's (the service layer holds the capability
/// that signs), and this layer only decides what the descriptor says and where it is rooted.
pub(crate) async fn found_drawer<E>(
    hive: &Arc<Hive>,
    by: IndividualId,
    new: NewDrawer,
    content: impl FnOnce(&DrawerDescriptor) -> Result<Automerge, E>,
) -> Result<FoundedDrawer, FoundError<E>> {
    // The descriptor's identity is known before it exists, which the second plan founds it under.
    let reservation = hive.reserve_doc();
    let descriptor_id = reservation.id();

    let mut batch = MembershipBatch::new();
    let admins = |who| Roots::Explicit(vec![(Principal::Founded(who), Power::Admin)]);
    // the founder is the root audience of Owners at Admin
    let owners = batch.found_group(Roots::Admins(Vec::new()));
    let meta = batch.found_group(Roots::Explicit(vec![(
        Principal::Founded(owners),
        Power::Edit,
    )]));
    let member_managers = batch.found_group(admins(owners));
    let members = batch.found_group(admins(member_managers));
    let curators = batch.found_group(admins(member_managers));
    let relays = batch.found_group(admins(owners));
    let drawer = batch.found_group(Roots::Explicit(vec![(
        Principal::Founded(owners),
        Power::Edit,
    )]));
    batch
        .add(curators, drawer, Power::Edit)
        .add(members, drawer, Power::Edit)
        .add(members, meta, Power::Read)
        // a relay joins its role at Read: the role's own supply caps content at Relay, and a
        // Relay-level membership would cap the metadata at Relay too
        .add(relays, drawer, Power::Relay)
        .add(relays, meta, Power::Read);
    let mut plan = Plan::new(hive);
    plan.memberships(by, batch);
    let nodes = hive
        .write_docs::<Infallible>(plan)
        .await
        .map_err(|error| FoundError::Plan {
            stage: Stage::Nodes,
            error,
        })?;

    let roles: Vec<(RoleKind, GroupKey)> = [
        (RoleKind::Owners, owners),
        (RoleKind::MemberManagers, member_managers),
        (RoleKind::Members, members),
        (RoleKind::Curators, curators),
        (RoleKind::Relays, relays),
        (RoleKind::Meta, meta),
    ]
    .into_iter()
    .map(|(role, node)| (role, key(nodes.group(node))))
    .collect();
    debug_assert_eq!(
        roles.iter().map(|(role, _)| role).collect::<Vec<_>>(),
        RoleKind::FOUNDING.iter().collect::<Vec<_>>()
    );
    let drawer_id = DrawerId::new(key(nodes.group(drawer)));
    let meta_node = nodes.group(meta);
    let owners_node = nodes.group(owners);

    let descriptor = DrawerDescriptor {
        drawer: drawer_id.node(),
        roles: roles
            .iter()
            .map(|(role, node)| RoleEntry {
                role: role.clone(),
                node: *node,
                extra: Default::default(),
            })
            .collect(),
        accepts: new.accepts,
        realm_default: new.realm_default,
        extra: Default::default(),
    };
    let first_history = content(&descriptor).map_err(FoundError::Content)?;
    let mut reverse = MembershipBatch::new();
    reverse.add(descriptor_id, nodes.group(drawer), Power::Relay);
    let mut plan = Plan::<_, Infallible>::new(hive);
    plan.memberships(by, reverse);
    plan.found(
        by,
        NewDoc {
            parents: Vec::new(),
            // Meta is the root audience, so every role that reads metadata reads the descriptor.
            // Owners is a root audience too, because keyhive lets a document's history be started
            // only by an Admin of a root audience (the founder administers Owners, not Meta). It
            // adds no one: Owners already holds Edit over Meta, and never rotates.
            roots: Some(vec![
                (Principal::Id(Identifier::from(meta_node)), Power::Edit),
                (Principal::Id(Identifier::from(owners_node)), Power::Edit),
            ]),
            content: Some(first_history),
            reservation: Some(&reservation),
        },
    )
    .map_err(|_| FoundError::Unstorable)?;
    hive.write_docs(plan)
        .await
        .map_err(|error| FoundError::Plan {
            stage: Stage::Descriptor,
            error,
        })?;

    Ok(FoundedDrawer {
        reference: DrawerRef {
            drawer: drawer_id,
            descriptor: crate::hive::doc_id(descriptor_id),
        },
        roles,
    })
}

/// The descriptor of `drawer` when nothing tells where it is: the doc the Drawer node itself
/// delegates to at Relay (the reverse edge written at founding). The only doc among the Drawer
/// node's direct members; every other member is a role.
///
/// `None` if the hive knows no such edge: the drawer was not founded on this layout, or its
/// certificates have not reached this node yet. A node that holds the drawer's [`DrawerRef`]
/// never asks.
pub(crate) async fn descriptor_by_edge(hive: &Hive, drawer: DrawerId) -> Option<DocId> {
    let node = Identifier::from_bytes(drawer.node().0).ok()?;
    let direct = hive.members_of(&[node], Reach::Direct).await;
    for (member, power) in direct.get(&node)? {
        if *power == Power::Relay && hive.known_as(*member).await == Some(Known::Document) {
            return Some(DocId::new(member.to_bytes()));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use automerge::ROOT;
    use automerge::transaction::Transactable;
    use big_hive::BigHive;
    use big_hive::Config;
    use big_hive::Embedder;
    use big_hive::KeyUnavailable;
    use big_hive::Seed;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use keyhive_sqlite::Kek;
    use sqlite_rs::Database;
    use sqlite_rs::RuntimeConfig;
    use sqlite_rs::SqliteRuntime;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    static SQLITE: std::sync::LazyLock<SqliteRuntime> = std::sync::LazyLock::new(|| {
        SqliteRuntime::new(RuntimeConfig {
            workers: 2,
            ..RuntimeConfig::default()
        })
    });

    /// A hive's storage and the seed of its one identity, which a real embedder keeps in a keyring.
    struct Storage {
        db: Database,
        who: IndividualId,
        seed: [u8; 32],
    }

    impl Embedder for Storage {
        type Db = Database;
        type Keks = Kek;
        type Rng = rand08::rngs::OsRng;

        fn db(&self) -> Database {
            self.db.clone()
        }

        fn clock(&self) -> big_automata::kit::Clock {
            Arc::new(web_time::Instant::now)
        }

        fn wall(&self) -> big_hive::WallClock {
            big_hive::WallClock::system()
        }

        fn rng(&self) -> Self::Rng {
            rand08::rngs::OsRng
        }

        fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>> {
            let found = (who == self.who).then(|| Seed::new(self.seed));
            futures::future::ready(found.ok_or(KeyUnavailable)).boxed()
        }

        fn keks(&self, _: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
            futures::future::ready(Ok(Kek::new(1, [7; 32]))).boxed()
        }
    }

    /// A hive on its own database with one registered individual.
    async fn hive() -> (Arc<Hive>, IndividualId) {
        let db = SQLITE.ephemeral(&[]).expect("an ephemeral database");
        for (table, migrations) in BigHive::<Database>::migrations() {
            db.apply_migrations(table, migrations).await.unwrap();
        }
        let who = IndividualId::try_from(
            ed25519_dalek::SigningKey::from_bytes(&[1; 32]).verifying_key(),
        )
        .expect("a signing key is a valid key");
        let hive = BigHive::open(
            Arc::new(Storage {
                db,
                who,
                seed: [1; 32],
            }),
            Config::default(),
        )
        .await;
        hive.register_individual(who)
            .await
            .expect("the embedder holds the seed");
        (hive, who)
    }

    fn identifier(node: GroupKey) -> Identifier {
        Identifier::from_bytes(node.0).expect("a founded group's key is a valid key")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_founded_drawer_has_its_nodes_roles_descriptor_and_discovery_edge() {
        let (hive, founder) = hive().await;
        let stated = Mutex::new(None);
        let founded = found_drawer(
            &hive,
            founder,
            NewDrawer {
                realm_default: true,
                accepts: DocKind::everything(),
            },
            |descriptor| {
                *stated.lock().unwrap() = Some(descriptor.clone());
                let mut history = Automerge::new();
                history
                    .transact(|tx| {
                        tx.put(ROOT, "descriptor", serde_json::to_string(descriptor).unwrap())
                    })
                    .map_err(|failure| failure.error)?;
                Ok::<_, automerge::AutomergeError>(history)
            },
        )
        .await
        .expect("the drawer is founded");

        // the descriptor states exactly the nodes that were founded, and this drawer
        let descriptor = stated.into_inner().unwrap().expect("the content was asked for");
        assert_eq!(descriptor.drawer_id(), founded.reference.drawer);
        assert!(descriptor.realm_default);
        let roles: BTreeMap<_, _> = founded.roles.iter().cloned().collect();
        assert_eq!(roles.len(), RoleKind::FOUNDING.len());
        for role in RoleKind::FOUNDING {
            assert_eq!(descriptor.role(&role), Some(roles[&role]), "{role:?}");
        }

        let power = async |agent: Identifier, resource: Identifier| {
            hive.agent_access_on(agent, resource).await
        };
        let me = Identifier::from(founder);
        let drawer = identifier(founded.reference.drawer.node());
        let descriptor_doc = Identifier::from_bytes(
            founded.reference.descriptor.to_bytes32().unwrap(),
        )
        .unwrap();

        // each role holds its portfolio over the Drawer node
        let direct = hive.members_of(&[drawer], Reach::Direct).await;
        let direct = &direct[&drawer];
        assert_eq!(direct[&identifier(roles[&RoleKind::Owners])], Power::Edit);
        assert_eq!(direct[&identifier(roles[&RoleKind::Members])], Power::Edit);
        assert_eq!(direct[&identifier(roles[&RoleKind::Curators])], Power::Edit);
        assert_eq!(direct[&identifier(roles[&RoleKind::Relays])], Power::Relay);
        assert_eq!(direct[&descriptor_doc], Power::Relay, "the discovery edge");
        let meta = identifier(roles[&RoleKind::Meta]);
        let meta_members = hive.members_of(&[meta], Reach::Direct).await;
        let meta_members = &meta_members[&meta];
        assert_eq!(meta_members[&identifier(roles[&RoleKind::Owners])], Power::Edit);
        assert_eq!(meta_members[&identifier(roles[&RoleKind::Members])], Power::Read);
        assert_eq!(meta_members[&identifier(roles[&RoleKind::Relays])], Power::Read);

        // the founder is an owner: it administers every class below and writes the descriptor
        for role in [RoleKind::Owners, RoleKind::MemberManagers, RoleKind::Members] {
            assert_eq!(power(me, identifier(roles[&role])).await, Some(Power::Admin), "{role:?}");
        }
        assert!(power(me, descriptor_doc).await >= Some(Power::Edit));

        // the descriptor is found from the drawer id alone
        assert_eq!(
            descriptor_by_edge(&hive, founded.reference.drawer).await,
            Some(founded.reference.descriptor.clone())
        );
        hive.shutdown().await;
    }
}
