//! The drawer across two nodes: each [`Site`] is a hive of its own with one individual and the
//! drawer service, linked to the others over real iroh ([`big_hive_iroh::testing::Peer`]). What a
//! node knows of a drawer another node runs is only what the keyhive reconciliation of the link
//! carried, so each scene waits on a public condition ([`until`]) and never drives a round.
//!
//! A drawer is handed to a joining node as its [`DrawerRef`], out of band, as a placement is; the
//! node takes an interest in the descriptor doc, which is how the hive fetches it from its peers
//! once the node stands in the drawer.

use std::sync::Arc;

use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_hive::Interest;
use big_hive::NewDoc;
use big_hive::Subject;
use big_hive_iroh::testing::Peer;
use big_hive_iroh::testing::until;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::Database;

use super::host::KeylineDrawers;
use super::test_hive::hive_with_db;
use crate::hive::Hive;

/// One node: a hive with one individual, the drawer service over its database, and the link end.
struct Site {
    hive: Arc<Hive>,
    who: IndividualId,
    drawers: KeylineDrawers,
    peer: Peer<Database>,
}

impl Site {
    async fn open(seed: u8) -> Self {
        let (hive, db, who) = hive_with_db(&[seed]).await;
        let who = who[0];
        let drawers = KeylineDrawers::open(&hive, db).await.unwrap();
        let node = hive.serve(who).await.expect("the individual serves");
        // the endpoint is the node's own key, not the individual's
        let peer = Peer::serve(Arc::clone(&hive), node, seed.wrapping_add(100)).await;
        Self {
            hive,
            who,
            drawers,
            peer,
        }
    }

    fn id(&self) -> Identifier {
        self.who.into()
    }

    /// Take up a drawer another node admitted this one to: want its descriptor, which the hive
    /// fetches from the peers that hold it, and follow the drawer once it arrives. The interest is
    /// held by the caller for as long as the drawer is wanted.
    async fn join(&self, reference: &DrawerRef) -> Interest<Database> {
        let descriptor = crate::hive::document_id(&reference.descriptor).unwrap();
        let interest = self
            .hive
            .interest(self.who, Subject::Document(descriptor))
            .await
            .expect("the hive is not draining");
        until("the descriptor arrives", async || {
            self.drawers.get(self.who, reference.clone()).await.is_ok()
        })
        .await;
        self.drawers
            .know(self.who, reference.clone(), false)
            .await
            .expect("the drawer is followed");
        interest
    }

    async fn view(&self, reference: &DrawerRef) -> Option<DrawerView> {
        self.drawers
            .list_drawers(self.who)
            .await
            .unwrap()
            .into_iter()
            .find(|view| view.drawer == *reference)
    }

    /// Wait for this node's view of `reference` to satisfy `held`.
    async fn view_where(
        &self,
        what: &str,
        reference: &DrawerRef,
        held: impl Fn(&DrawerView) -> bool,
    ) -> DrawerView {
        let mut seen = None;
        until(what, async || {
            seen = self.view(reference).await;
            seen.as_ref().is_some_and(&held)
        })
        .await;
        seen.expect("held")
    }

    async fn stop(self) {
        self.peer.stop().await;
        drop(self.drawers);
        self.hive.shutdown().await;
    }
}

fn lists(view: &DrawerView, doc: &big_cabinet_core::DocId) -> bool {
    view.docs
        .iter()
        .any(|listed| listed.doc == *doc && listed.state == EntryState::Listed)
}

/// Two linked sites, A with a drawer and a listed doc in it, and B a member of it at `level`.
struct Scene {
    a: Site,
    b: Site,
    reference: DrawerRef,
    listed: big_cabinet_core::DocId,
    _interest: Interest<Database>,
    _connection: big_hive_iroh::IrohConnection,
}

impl Scene {
    async fn open(level: MemberLevel) -> Self {
        let (a, b) = (Site::open(1).await, Site::open(2).await);
        let connection = a.peer.link(&b.peer).await;
        let reference = a
            .drawers
            .create(a.who, DocKind::everything(), false)
            .await
            .unwrap();
        let listed = a
            .drawers
            .add_doc(
                a.who,
                AddDoc {
                    drawer: reference.clone(),
                    doc: None,
                },
            )
            .await
            .unwrap();
        assert!(listed.listed, "an owner's doc is listed at once");
        a.drawers
            .get(a.who, reference.clone())
            .await
            .unwrap()
            .add_member(b.id(), level)
            .await
            .unwrap();
        let interest = b.join(&reference).await;
        Self {
            a,
            b,
            reference,
            listed: listed.doc,
            _interest: interest,
            _connection: connection,
        }
    }

    async fn stop(self) {
        // the interest and the connection hold the hives, which stop only once they are let go
        let Self {
            a,
            b,
            _interest,
            _connection,
            ..
        } = self;
        drop((_interest, _connection));
        b.stop().await;
        a.stop().await;
    }
}

/// An owner on A adds a member on B: after the reconciliation B's listing shows the drawer, B's
/// standing in it, and the docs A lists.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_added_on_another_node_sees_the_drawer_and_its_listed_docs() {
    let scene = Scene::open(MemberLevel::Edit).await;
    let view = scene
        .b
        .view_where("B lists the drawer with A's doc", &scene.reference, |view| {
            lists(view, &scene.listed)
        })
        .await;
    assert_eq!(
        view.standing,
        Standing::Member {
            level: MemberLevel::Edit
        }
    );
    scene.stop().await;
}

/// A doc a plain member on B adds from elsewhere is shared into the drawer but stays unlisted
/// until a curator on A attests it, which then reaches B's listing.
#[tokio::test(flavor = "multi_thread")]
async fn a_doc_shared_from_another_node_stays_unlisted_until_a_curator_attests_it() {
    let scene = Scene::open(MemberLevel::Edit).await;
    let (a, b) = (&scene.a, &scene.b);
    let doc = b
        .hive
        .create_doc(b.who, NewDoc::default())
        .await
        .expect("B founds a doc");
    let shared = crate::hive::doc_id(doc);
    let added = b
        .drawers
        .add_doc(
            b.who,
            AddDoc {
                drawer: scene.reference.clone(),
                doc: Some(shared.clone()),
            },
        )
        .await
        .unwrap();
    assert!(!added.listed, "a plain member's signature does not list");
    // A's listing does not list it either, once the supply has reached A
    a.drawers.listing().catch_up().await.unwrap();
    assert!(!lists(&a.view(&scene.reference).await.unwrap(), &shared));

    // A, a curator, attests it once B's supply into the drawer's Shared role has reached A: the
    // supply is what the listing judges the doc from, so it is the condition to wait on
    let open = a.drawers.get(a.who, scene.reference.clone()).await.unwrap();
    let shared_role = Identifier::from_bytes(
        open.descriptor()
            .role(&RoleKind::Shared)
            .expect("a drawer is founded with its Shared role")
            .0,
    )
    .unwrap();
    until("B's supply reaches A", async || {
        a.hive
            .supplies_into(shared_role)
            .await
            .iter()
            .any(|supplied| supplied.subject == Identifier::from(doc))
    })
    .await;
    open.attest(doc).await.unwrap();
    scene
        .b
        .view_where("B lists the attested doc", &scene.reference, |view| {
            lists(view, &shared)
        })
        .await;
    drop(open);
    scene.stop().await;
}

/// A removes B from the drawer: B's view of it goes Lapsed, with nothing listed, and stays so.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_removed_on_another_node_lapses_there() {
    let scene = Scene::open(MemberLevel::Read).await;
    scene
        .a
        .drawers
        .get(scene.a.who, scene.reference.clone())
        .await
        .unwrap()
        .remove_member(scene.b.id())
        .await
        .unwrap();
    let view = scene
        .b
        .view_where("B's view lapses", &scene.reference, |view| {
            matches!(view.standing, Standing::Lapsed { .. })
        })
        .await;
    assert!(view.docs.is_empty(), "a lapsed drawer lists nothing");
    scene.stop().await;
}

/// B is a member manager; a rotation on A that removes B locks it out: B's view lapses and it can
/// no longer open the drawer to administer it.
#[tokio::test(flavor = "multi_thread")]
async fn a_rotation_on_another_node_locks_out_a_removed_manager() {
    let scene = Scene::open(MemberLevel::Read).await;
    let (a, b) = (&scene.a, &scene.b);
    let mut open = a.drawers.get(a.who, scene.reference.clone()).await.unwrap();
    open.add_member_manager(b.id()).await.unwrap();
    // B now administers Members: it can add people itself
    let as_manager = b.drawers.get(b.who, scene.reference.clone()).await.unwrap();
    until("B administers the drawer's members", async || {
        as_manager
            .add_member(a.id(), MemberLevel::Read)
            .await
            .is_ok()
    })
    .await;
    open.rotate(b.id()).await.unwrap();
    b.view_where("B's view lapses after the rotation", &scene.reference, |view| {
        matches!(view.standing, Standing::Lapsed { .. })
    })
    .await;
    assert!(b.drawers.get(b.who, scene.reference.clone()).await.is_err());
    drop((open, as_manager));
    scene.stop().await;
}
