//! Two curators of one drawer who add to it and remove from it while they can't reach each other.

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::Change;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::service::AssignableRole;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_hive::SyncDocReceipt;
use keyhive_crypto::identifier::Identifier;
use service_utils_rs::StopToken;

use super::Command;
use super::IndividualId;
use super::Mesh;
use crate::authority::DomainAuthority;
use crate::hive::document_id;
use crate::index::datum_set::RosterEntry;
use crate::keyline_drawers::follow::sync_roster_docs;
use crate::keyline_drawers::invites::tests::Site;
use crate::keyline_drawers::invites::tests::id_of;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::test_hive::add_entry;
use crate::keyline_drawers::test_hive::project;
use crate::keyline_drawers::test_hive::remove_doc;
use crate::keyline_drawers::test_hive::start_datum_worker;
use crate::keyline_drawers::test_hive::whole;

struct Pair {
    mesh: Mesh,
    alice: Site,
    bob: Site,
    owner: OpenDrawer,
    curator: OpenDrawer,
    /// Alice's and Bob's, which project the rosters they hold.
    workers: [StopToken; 2],
    roster: DocId,
    doc: DocId,
}

impl Pair {
    async fn partitioned() -> Self {
        let mesh = Mesh::start();
        let alice = Site::boot(0, &mesh).await;
        let bob = Site::boot(1, &mesh).await;
        let drawer = alice
            .drawers
            .create(DocKind::everything(), false)
            .await
            .unwrap();
        let owner = alice.drawers.open_drawer(drawer).await.unwrap();
        let offer = bob.drawers.prepare_admission(drawer).await.unwrap();
        let group = id_of(offer.group);
        let steward = owner.acting().steward;
        let a = owner.acting().device;
        let b = offer.card.id();
        alice
            .test
            .hive
            .receive_keyhive_contact_card(steward, &offer.card)
            .await
            .unwrap();
        alice
            .test
            .hive
            .welcome_keyhive_events(steward, group, Identifier::from(b), &offer.proof)
            .await
            .unwrap();
        // Bob keeps his ordinary editing membership even if he loses his curator seat.
        owner
            .admit(group, KnownInviteGrantRole::MemberEdit)
            .await
            .unwrap();
        owner
            .admit(group, KnownInviteGrantRole::Curator)
            .await
            .unwrap();
        let doc = alice.drawers.create_owned(drawer, "Owned").await.unwrap();

        Self::connect(&alice, &bob, a, b).await;
        bob.test
            .hive
            .sync_doc_with_peer(b, document_id(&drawer.doc()).unwrap(), a.into())
            .await
            .unwrap();
        bob.drawers.follow_admitted().await.unwrap();
        let curator = bob.drawers.open_drawer(drawer).await.unwrap();
        assert!(owner.is_curator().await.unwrap());
        assert!(curator.is_curator().await.unwrap());
        let (at_alice, _) = start_datum_worker(alice.drawers.datum_set(), &alice.test.hive).await;
        let (at_bob, _) = start_datum_worker(bob.drawers.datum_set(), &bob.test.hive).await;
        let roster = crate::hive::doc_id(owner.verified_roster_source().await.unwrap());
        let pair = Self {
            mesh,
            alice,
            bob,
            owner,
            curator,
            workers: [at_alice, at_bob],
            roster,
            doc,
        };
        pair.pull(&pair.bob, b, a).await;
        pair.check_both(true).await;
        pair.bob.endpoint.unserve(b).await;
        pair
    }

    async fn connect(alice: &Site, bob: &Site, a: IndividualId, b: IndividualId) {
        bob.endpoint
            .request(|done| Command::Connect {
                from: (bob.endpoint.site, b),
                destinations: vec![(alice.endpoint.site, a)],
                done,
            })
            .await
            .unwrap();
        bob.test
            .hive
            .sync_keyhive_with_peer(b, a.into())
            .await
            .unwrap();
    }

    /// Take what `peer` holds of the graph and the roster into `site`, acting as `by`.
    async fn pull(&self, site: &Site, by: IndividualId, peer: IndividualId) {
        let hive = &site.test.hive;
        hive.sync_keyhive_with_peer(by, peer.into()).await.unwrap();
        let roster = document_id(&self.roster).unwrap();
        assert_eq!(
            hive.sync_doc_with_peer(by, roster, peer.into())
                .await
                .unwrap(),
            SyncDocReceipt::Applied
        );
    }

    async fn exchange(&self) {
        let (a, b) = (self.owner.acting().device, self.curator.acting().device);
        self.pull(&self.alice, a, b).await;
        self.pull(&self.bob, b, a).await;
    }

    async fn reconnect(&self) {
        let (a, b) = (self.owner.acting().device, self.curator.acting().device);
        self.bob.endpoint.serve(b).await;
        Self::connect(&self.alice, &self.bob, a, b).await;
        self.exchange().await;
    }

    /// What `site` lists once it has projected the roster it holds. The entry is there either way:
    /// a removal is stated beside it.
    async fn check(&self, site: &Site, listed: bool) {
        let drawers = &site.drawers;
        sync_roster_docs(drawers, &site.test.hive).await.unwrap();
        let index = drawers.datum_set();
        project(index, &site.test.hive, &self.roster).await;
        let key = DatumKey::from_text(DrawerDocEntry::ID, self.doc.to_string()).unwrap();
        assert_eq!(
            index.roster_entries(&self.roster).await.unwrap().get(&key),
            Some(&RosterEntry {
                listed: true,
                removed: !listed,
            }),
            "site {}",
            site.endpoint.site
        );
        let drawer = self.owner.drawer();
        let page = drawers
            .list_entries(&DomainAuthority::Operator, whole(drawer))
            .await
            .unwrap();
        let origins: Vec<_> = page
            .changes
            .iter()
            .map(|change| match change {
                Change::Put(put) => (&put.entry.item, put.entry.origin),
                other => panic!("a snapshot is all puts: {other:?}"),
            })
            .collect();
        let item = Item::doc(self.doc.clone());
        let expected = listed.then_some((&item, EntryKind::Owned));
        assert_eq!(
            origins,
            Vec::from_iter(expected),
            "site {}",
            site.endpoint.site
        );
    }

    async fn check_both(&self, listed: bool) {
        self.check(&self.alice, listed).await;
        self.check(&self.bob, listed).await;
    }

    async fn add(&self, site: &Site) {
        let drawer = self.owner.drawer();
        let item = Item::doc(self.doc.clone());
        let added = add_entry(&site.drawers, drawer, item, Share::none())
            .await
            .unwrap();
        assert_eq!(added.entry.origin, EntryKind::Owned);
    }

    async fn remove(&self, site: &Site) {
        remove_doc(&site.drawers, self.owner.drawer(), &self.doc)
            .await
            .unwrap();
    }

    async fn shutdown(self) {
        drop((self.owner, self.curator));
        for worker in self.workers {
            worker.stop().await;
        }
        self.bob.shutdown().await;
        self.alice.shutdown().await;
        self.mesh.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn partitioned_add_does_not_reverse_an_unseen_removal() {
    let pair = Pair::partitioned().await;
    pair.remove(&pair.alice).await;
    pair.remove(&pair.bob).await;
    pair.check_both(false).await;
    pair.add(&pair.alice).await;
    pair.check(&pair.alice, true).await;
    pair.check(&pair.bob, false).await;

    // Bob's independent removal was not among those Alice took back.
    pair.reconnect().await;
    pair.check_both(false).await;
    pair.add(&pair.bob).await;
    pair.exchange().await;
    pair.check_both(true).await;
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn late_removal_arrives_but_does_not_count_after_its_curator_lost_the_seat() {
    let mut pair = Pair::partitioned().await;
    pair.remove(&pair.bob).await;
    pair.check(&pair.bob, false).await;
    pair.owner
        .set_role(
            id_of(pair.curator.acting().group),
            AssignableRole::MemberEdit,
            None,
        )
        .await
        .unwrap();
    pair.check(&pair.alice, true).await;
    let roster = document_id(&pair.roster).unwrap();
    let stored = async || {
        let state = pair.alice.test.hive.doc_head_state(&roster).await;
        state.unwrap().tree_rev
    };
    let before = stored().await;

    pair.reconnect().await;
    assert!(
        stored().await > before,
        "Bob's removal reached Alice, who keeps it without counting it"
    );
    assert!(!pair.curator.is_curator().await.unwrap());
    pair.check_both(true).await;
    pair.shutdown().await;
}
