use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::MemberLevel;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::Command;
use super::Mesh;
use crate::hive::doc_id;
use crate::hive::document_id;
use crate::keyline_drawers::invites::tests::Site;
use crate::keyline_drawers::invites::tests::id_of;
use crate::keyline_drawers::members::OpenDrawer;

struct Pair {
    mesh: Mesh,
    alice: Site,
    bob: Site,
    owner: OpenDrawer,
    curator: OpenDrawer,
    doc: DocumentId,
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
        let owner = alice.drawers.get(drawer.clone()).await.unwrap();
        let offer = bob.drawers.prepare_admission(drawer.clone()).await.unwrap();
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
        owner.add_member(group, MemberLevel::Edit).await.unwrap();
        owner.add_curator(group).await.unwrap();
        let owned = alice
            .drawers
            .create_owned(drawer.drawer, "Owned")
            .await
            .unwrap();
        let doc = document_id(&owned).unwrap();

        Self::connect(&alice, &bob, a, b).await;
        bob.test
            .hive
            .sync_doc_with_peer(b, document_id(&drawer.descriptor).unwrap(), a.into())
            .await
            .unwrap();
        bob.drawers.follow_admitted().await.unwrap();
        let curator = bob.drawers.get(drawer).await.unwrap();
        assert!(owner.is_curator().await.unwrap());
        assert!(curator.is_curator().await.unwrap());
        let pair = Self {
            mesh,
            alice,
            bob,
            owner,
            curator,
            doc,
        };
        pair.check_both(EntryState::Listed).await;
        pair.bob.endpoint.unserve(b).await;
        pair
    }

    async fn connect(alice: &Site, bob: &Site, a: super::IndividualId, b: super::IndividualId) {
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

    async fn pull_from_bob(&self) {
        self.alice
            .test
            .hive
            .sync_keyhive_with_peer(
                self.owner.acting().device,
                self.curator.acting().device.into(),
            )
            .await
            .unwrap();
    }

    async fn reconnect(&self) {
        let a = self.owner.acting().device;
        let b = self.curator.acting().device;
        self.bob.endpoint.serve(b).await;
        Self::connect(&self.alice, &self.bob, a, b).await;
        self.pull_from_bob().await;
    }

    async fn check(&self, site: &Site, expected: EntryState) {
        let listing = site.drawers.listing();
        listing.catch_up().await.unwrap();
        let entry = listing
            .entry(self.owner.reference().drawer, &doc_id(self.doc))
            .await
            .unwrap()
            .expect("the owned entry survives moderation");
        assert_eq!(
            (entry.kind, entry.state),
            (EntryKind::Owned, expected),
            "site {}",
            site.endpoint.site
        );
    }

    async fn check_both(&self, expected: EntryState) {
        self.check(&self.alice, expected).await;
        self.check(&self.bob, expected).await;
    }

    async fn add(&self, site: &Site) {
        let added = site
            .drawers
            .add_doc(AddDoc {
                drawer: self.owner.reference().drawer,
                doc: doc_id(self.doc),
            })
            .await
            .unwrap();
        assert_eq!(added.kind, EntryKind::Owned);
    }

    async fn shutdown(self) {
        drop((self.owner, self.curator));
        self.bob.shutdown().await;
        self.alice.shutdown().await;
        self.mesh.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn partitioned_add_does_not_reverse_an_unseen_delisting() {
    let pair = Pair::partitioned().await;
    pair.owner.delist(pair.doc).await.unwrap();
    pair.curator.delist(pair.doc).await.unwrap();
    pair.check_both(EntryState::Delisted).await;
    pair.add(&pair.alice).await;
    pair.check(&pair.alice, EntryState::Listed).await;
    pair.check(&pair.bob, EntryState::Delisted).await;

    // Bob's independent delisting was not in the set Alice reversed.
    pair.reconnect().await;
    pair.check_both(EntryState::Delisted).await;
    pair.add(&pair.bob).await;
    pair.pull_from_bob().await;
    pair.check_both(EntryState::Listed).await;
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn late_delisting_arrives_but_does_not_count_after_curator_removal() {
    let pair = Pair::partitioned().await;
    pair.curator.delist(pair.doc).await.unwrap();
    pair.check(&pair.bob, EntryState::Delisted).await;
    let subject = Identifier::from(pair.doc);
    let delisted = id_of(pair.owner.role_node(RoleKind::Delisted).unwrap());
    let bob = pair.bob.test.hive.delegations_about(&[subject]).await;
    let late = bob[&subject]
        .iter()
        .find(|edge| edge.audience == delisted && edge.power == Power::Relay)
        .expect("Bob signed the offline delisting")
        .id;
    let arrived = async || {
        pair.alice.test.hive.delegations_about(&[subject]).await[&subject]
            .iter()
            .any(|edge| edge.id == late)
    };
    pair.owner
        .remove_curator(id_of(pair.curator.acting().group))
        .await
        .unwrap();
    assert!(
        !arrived().await,
        "Alice removed Bob before seeing his delisting"
    );
    pair.check(&pair.alice, EntryState::Listed).await;

    pair.reconnect().await;
    assert!(
        arrived().await,
        "the exact delisting reached Alice after removal"
    );
    assert!(!pair.curator.is_curator().await.unwrap());
    pair.check_both(EntryState::Listed).await;
    pair.shutdown().await;
}
