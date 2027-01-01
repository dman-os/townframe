use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc_ticket::PrekeyBundleAccess;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::invite::encode_b64url;
use big_cabinet_core::text::TITLE;
use big_cabinet_core::text::TextDatum;
use big_hive::MembershipBatch;
use ed25519_dalek::SigningKey;
use rand08::rngs::OsRng;
use serde_json::json;

use super::*;
use crate::hive::Founding;
use crate::keyline_drawers::invites::InviteNetwork;
use crate::keyline_drawers::invites::doc_ops::edit_hydrated;
use crate::keyline_drawers::invites::doc_ops::read_datum;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;
use crate::keyline_drawers::invites::doc_ops::write_datum;
use crate::keyline_drawers::invites::document::node;
use crate::keyline_drawers::invites::document::reference;
use crate::keyline_drawers::invites::tests::Mesh;
use crate::keyline_drawers::invites::tests::MeshEndpoint;
use crate::keyline_drawers::invites::tests::Site;
use crate::keyline_drawers::invites::tests::until;
use crate::keyline_drawers::members::OpenDrawer;

/// A shared document in its own read-only drawer, served by the site that founded it.
struct Shared {
    open: OpenDrawer,
    doc: DocId,
    node: NodeTicket,
}

impl Shared {
    async fn found(site: &Site, reader: &PrekeyBundle, initial_title: &str) -> Self {
        let hive = &site.test.hive;
        let realms = site.drawers.realms();
        let steward = realms.mint_invite_individual(hive, false).await.unwrap();
        let device = realms.mint_invite_individual(hive, true).await.unwrap();
        let open = site
            .drawers
            .found_temporary(steward, device, &reader.contact_card())
            .await
            .unwrap();
        let reservation = hive.reserve_doc();
        let mut history = Automerge::new();
        let mut tx = history.transaction();
        write_datum(&mut tx, TITLE, &TextDatum::plain(initial_title)).unwrap();
        tx.commit();
        let doc = site
            .drawers
            .found_in(&open, &reservation, history)
            .await
            .unwrap();
        let card = hive.local_keyhive_contact_card(device).await.to_bytes();
        let node = node(&card, &[MeshEndpoint::addr(site.endpoint.site)]);
        Self { open, doc, node }
    }

    fn ticket(&self, reader: &PrekeyBundle) -> DocTicket {
        DocTicket {
            drawer: self.open.drawer(),
            doc: self.doc.clone(),
            access: DocAccess::PrekeyBundle(PrekeyBundleAccess {
                bundle: encode_b64url(reader.to_bytes().as_slice()),
                extra: Default::default(),
            }),
            via: vec![reference::<NodeTicket>("target-0")],
            extra: Default::default(),
        }
    }
}

fn holder(ticket: &DocTicket, node: &NodeTicket) -> Automerge {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    write_datum(&mut tx, "main", ticket).unwrap();
    write_datum(&mut tx, "target-0", node).unwrap();
    tx.commit();
    doc
}

/// Put `ticket` in a new document of `site` and follow it.
async fn follow(site: &Site, ticket: &DocTicket, node: &NodeTicket) -> Result<DocId, Unread> {
    let held = hold(site, ticket, node).await;
    site.drawers
        .follow_doc_ticket_within(&held, "main", Reach::Fetch, Duration::from_secs(20))
        .await
        .unwrap()
}

async fn hold(site: &Site, ticket: &DocTicket, node: &NodeTicket) -> DocId {
    let document = Founding::new()
        .with_history(holder(ticket, node))
        .found(&site.test.hive, site.test.people[0].steward)
        .await
        .unwrap();
    crate::hive::doc_id(document)
}

async fn read_title(site: &Site, doc: &DocId) -> Option<String> {
    read_hydrated(&site.test.hive, doc, |doc| {
        Ok(read_datum::<TextDatum>(doc, TITLE)
            .unwrap()
            .map(|text| text.value))
    })
    .await
    .unwrap()
    .flatten()
}

/// Whether `site` serves `reader`: only an individual that is served can dial.
async fn serves(site: &Site, reader: &PrekeyBundle, node: &NodeTicket) -> bool {
    let contact = contact(node).unwrap();
    let reader = GroupKey(Identifier::from(reader.individual_id()).to_bytes());
    match site
        .endpoint
        .connect_individual(&contact.addresses, reader, &contact.card)
        .await
    {
        Ok(()) => true,
        Err(error) if error == "local individual is not served" => false,
        Err(error) => panic!("{error}"),
    }
}

async fn assert_put_away(site: &Site, reader: &PrekeyBundle, node: &NodeTicket) {
    assert!(!serves(site, reader, node).await);
    let kept = site.drawers.realms().invite_individuals().await.unwrap();
    let kept = kept
        .iter()
        .find(|kept| kept.individual == reader.individual_id())
        .expect("the reader's keys stay, or the document could not be read again");
    assert!(kept.frozen && !kept.served, "a restart must not serve it");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_follows_a_ticket_and_stops_serving_its_reader() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let carol = Site::boot(2, &mesh).await;
    let reader = PrekeyBundle::mint_single_prekey(&mut OsRng);
    let shared = Shared::found(&alice, &reader, "Alice").await;
    let ticket = shared.ticket(&reader);

    // Two reads at once are the same individual, so neither may stop the other's session.
    let (first, second) = tokio::join!(
        follow(&bob, &ticket, &shared.node),
        follow(&bob, &ticket, &shared.node),
    );
    assert_eq!(first, Ok(shared.doc.clone()));
    assert_eq!(second, Ok(shared.doc.clone()));
    assert_eq!(
        read_title(&bob, &shared.doc).await.as_deref(),
        Some("Alice")
    );
    assert_put_away(&bob, &reader, &shared.node).await;

    // With its node gone the document is still readable where it is held, and unavailable where not.
    let device = shared.open.acting().device;
    alice.endpoint.unserve(device).await;
    assert_eq!(
        follow(&bob, &ticket, &shared.node).await,
        Ok(shared.doc.clone())
    );
    assert_eq!(
        follow(&carol, &ticket, &shared.node).await,
        Err(Unread::Unreachable)
    );
    // One that names nobody can never be fetched, and that is told apart.
    let nowhere = DocTicket {
        via: Vec::new(),
        ..ticket.clone()
    };
    assert_eq!(
        follow(&carol, &nowhere, &shared.node).await,
        Err(Unread::NoRoute)
    );
    alice.endpoint.serve(device).await;
    assert_put_away(&carol, &reader, &shared.node).await;
    assert_eq!(
        follow(&carol, &ticket, &shared.node).await,
        Ok(shared.doc.clone())
    );
    assert_put_away(&carol, &reader, &shared.node).await;

    // An open drawer holds its hive, which must be let go before its node stops.
    drop(shared);
    for site in [carol, bob, alice] {
        site.shutdown().await;
    }
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follow_that_times_out_or_is_cancelled_stops_serving_its_reader() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let reader = PrekeyBundle::mint_single_prekey(&mut OsRng);
    let shared = Shared::found(&alice, &reader, "Alice").await;
    // The node answers, and never has this drawer.
    let stuck = DocTicket {
        drawer: DrawerId::of(&crate::hive::doc_id(alice.test.hive.reserve_doc().id())).unwrap(),
        ..shared.ticket(&reader)
    };
    let held = hold(&bob, &stuck, &shared.node).await;

    let timed_out = bob
        .drawers
        .follow_doc_ticket_within(&held, "main", Reach::Fetch, Duration::from_millis(500))
        .await
        .unwrap();
    assert_eq!(timed_out, Err(Unread::TimedOut));
    assert_put_away(&bob, &reader, &shared.node).await;

    tokio::select! {
        read = bob.drawers.follow_doc_ticket(&held, "main", Reach::Fetch) => panic!("{read:?}"),
        () = until("the reader is served", || serves(&bob, &reader, &shared.node)) => (),
    }
    until("the reader of a cancelled read is stopped", || async {
        !serves(&bob, &reader, &shared.node).await
    })
    .await;
    assert_put_away(&bob, &reader, &shared.node).await;

    drop(shared);
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}

/// Rooting and reader-standing checks still guard a neutral ticket before the caller reads datums.
#[tokio::test(flavor = "multi_thread")]
async fn a_hostile_ticket_does_not_reach_other_documents() {
    let mesh = Mesh::start();
    let mallory = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let reader = PrekeyBundle::mint_single_prekey(&mut OsRng);
    let real = Shared::found(&mallory, &reader, "Alice").await;
    let copy = Shared::found(&mallory, &reader, "Mallory").await;
    let ticket = real.ticket(&reader);

    // Bob legitimately holds both documents before the swapped ticket pairs them together.
    assert_eq!(
        follow(&bob, &ticket, &real.node).await,
        Ok(real.doc.clone())
    );
    assert_eq!(
        follow(&bob, &copy.ticket(&reader), &copy.node).await,
        Ok(copy.doc.clone())
    );

    // Alice's document under another drawer, which holds nothing on it.
    let swapped = DocTicket {
        drawer: copy.open.drawer(),
        ..ticket.clone()
    };
    assert_eq!(
        follow(&bob, &swapped, &real.node).await,
        Err(Unread::Invalid)
    );

    // Alice's document shared into Mallory's drawer, which reads it but is not its root.
    let mut batch = MembershipBatch::new();
    batch.add(
        copy.open.node(),
        crate::hive::document_id(&real.doc).unwrap(),
        Power::Read,
    );
    let device = real.open.acting().device;
    real.open.commit(device, batch).await.unwrap();
    let unrooted = DocTicket {
        doc: real.doc.clone(),
        ..copy.ticket(&reader)
    };
    assert_eq!(
        follow(&bob, &unrooted, &copy.node).await,
        Err(Unread::Invalid)
    );

    // A document Bob holds in a drawer of his own, named by a ticket whose reader cannot read it.
    let bobs_reader = PrekeyBundle::mint_single_prekey(&mut OsRng);
    let private = Shared::found(&bob, &bobs_reader, "Private").await;
    assert_eq!(
        follow(&bob, &private.ticket(&bobs_reader), &private.node).await,
        Ok(private.doc.clone())
    );
    assert_eq!(
        follow(&bob, &private.ticket(&reader), &real.node).await,
        Err(Unread::Invalid)
    );
    assert_put_away(&bob, &reader, &real.node).await;

    drop((real, copy, private));
    bob.shutdown().await;
    mallory.shutdown().await;
    mesh.shutdown().await;
}

/// Everything here is refused before anything is dialed.
#[test]
fn a_ticket_is_bounded_and_names_only_nodes_of_its_own_document() {
    let reader = PrekeyBundle::mint_single_prekey(&mut OsRng);
    let node = node(&reader.contact_card().to_bytes(), &[MeshEndpoint::addr(0)]);
    let key = |seed: u8| {
        let public = SigningKey::from_bytes(&[seed; 32])
            .verifying_key()
            .to_bytes();
        DocId::new(public)
    };
    let ticket = DocTicket {
        drawer: DrawerId::of(&key(1)).unwrap(),
        doc: key(2),
        access: DocAccess::PrekeyBundle(PrekeyBundleAccess {
            bundle: encode_b64url(reader.to_bytes().as_slice()),
            extra: Default::default(),
        }),
        via: vec![reference::<NodeTicket>("target-0")],
        extra: Default::default(),
    };
    let refusal = |ticket: &DocTicket, node: &NodeTicket| {
        Ticket::read(&holder(ticket, node), "main")
            .err()
            .map(|error| error.to_string())
    };
    let altered = |alter: &dyn Fn(&mut DocTicket)| {
        let mut ticket = ticket.clone();
        alter(&mut ticket);
        refusal(&ticket, &node)
    };
    let bundle = |bundle: String| {
        DocAccess::PrekeyBundle(PrekeyBundleAccess {
            bundle,
            extra: Default::default(),
        })
    };

    assert_eq!(refusal(&ticket, &node), None);
    assert_eq!(altered(&|t| t.via.clear()), None);
    assert_eq!(altered(&|t| t.via = vec![t.via[0].clone(); MAX_VIA]), None);

    // The same slot in a concrete document, which Bob may well hold.
    let foreign = DatumReference::new(
        ReferenceDocId::Concrete(key(3)),
        DatumKey::from_text(NodeTicket::ID, "target-0").unwrap(),
    );
    let local = "expected a local org.example.daybook.nodeTicket reference";
    let oversized = "oversized ticket";
    for (alter, why) in [
        (
            &(|t: &mut DocTicket| t.via = vec![foreign.clone()]) as &dyn Fn(&mut DocTicket),
            local,
        ),
        (&|t| t.via = vec![reference::<DocTicket>("main")], local),
        (
            &|t| t.via = vec![reference::<NodeTicket>("absent")],
            "missing org.example.daybook.nodeTicket/absent",
        ),
        (&|t| t.via = vec![t.via[0].clone(); MAX_VIA + 1], oversized),
        (
            &|t| t.access = bundle("A".repeat(MAX_BUNDLE + 1)),
            oversized,
        ),
        (
            &|t| {
                t.access = serde_json::from_value(
                    json!({"$type": "org.example.daybook.docTicket.publishedKey"}),
                )
                .unwrap();
            },
            "this build does not know the ticket's access",
        ),
    ] {
        assert_eq!(altered(alter).as_deref(), Some(why));
    }
    assert!(altered(&|t| t.access = bundle("AAAA".into())).is_some());
    // About half of all encodings are not keys, and a document's id is a key.
    let off_curve = (0..=u8::MAX)
        .map(|byte| DocId::new([byte; 32]))
        .find(|doc| crate::hive::document_id(doc).is_err())
        .unwrap();
    assert!(altered(&|t| t.doc = off_curve.clone()).is_some());
    assert!(altered(&|t| t.drawer = DrawerId::of(&off_curve).unwrap()).is_some());

    let address = || node.addresses[0].clone();
    for addresses in [vec![address(); 9], vec!["x".repeat(8193)]] {
        let node = NodeTicket {
            addresses,
            ..node.clone()
        };
        assert_eq!(
            refusal(&ticket, &node).as_deref(),
            Some("oversized invite contact")
        );
    }
    let node = NodeTicket {
        contact_card: "A".repeat(65537),
        ..node.clone()
    };
    assert_eq!(
        refusal(&ticket, &node).as_deref(),
        Some("oversized invite contact")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_and_refresh_pull_updated_document_content() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let reader = PrekeyBundle::mint_single_prekey(&mut OsRng);
    let shared = Shared::found(&alice, &reader, "Alice").await;
    let ticket = shared.ticket(&reader);
    let held = hold(&bob, &ticket, &shared.node).await;
    let target_doc = crate::hive::document_id(&shared.doc).unwrap();
    let serving_peer: Identifier =
        keyhive_core::contact_card::ContactCard::from_bytes(&contact(&shared.node).unwrap().card)
            .unwrap()
            .id()
            .into();

    // Initial fetch reads "Alice".
    let initial = bob
        .drawers
        .follow_doc_ticket_within(&held, "main", Reach::Fetch, Duration::from_secs(20))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial, shared.doc);
    assert_eq!(read_title(&bob, &initial).await.as_deref(), Some("Alice"));

    // Alice updates the document title to "Alice v2".
    edit_hydrated(
        &alice.test.hive,
        &shared.doc,
        shared.open.acting().device,
        |tx| write_datum(tx, TITLE, &TextDatum::plain("Alice v2")),
    )
    .await
    .unwrap();

    // Plain Reach::Fetch while clean stays on the held copy.
    let cached = bob
        .drawers
        .follow_doc_ticket_within(&held, "main", Reach::Fetch, Duration::from_secs(20))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read_title(&bob, &cached).await.as_deref(), Some("Alice"));

    // Marking the document stale makes Reach::Fetch pull the update and clear stale.
    bob.test.hive.mark_doc_stale(&target_doc).await;
    assert_eq!(
        bob.test
            .hive
            .doc_freshness(&target_doc)
            .await
            .map(|f| f.stale),
        Some(true)
    );
    let refreshed = bob
        .drawers
        .follow_doc_ticket_within(&held, "main", Reach::Fetch, Duration::from_secs(20))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read_title(&bob, &refreshed).await.as_deref(),
        Some("Alice v2")
    );
    let freshness = bob.test.hive.doc_freshness(&target_doc).await.unwrap();
    assert!(!freshness.stale);
    assert_eq!(freshness.source_peer, Some(serving_peer));
    assert_put_away(&bob, &reader, &shared.node).await;

    // Alice updates again; explicit Reach::Refresh pulls even without a staleness mark.
    edit_hydrated(
        &alice.test.hive,
        &shared.doc,
        shared.open.acting().device,
        |tx| write_datum(tx, TITLE, &TextDatum::plain("Alice v3")),
    )
    .await
    .unwrap();
    let forced = bob
        .drawers
        .follow_doc_ticket_within(&held, "main", Reach::Refresh, Duration::from_secs(20))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read_title(&bob, &forced).await.as_deref(), Some("Alice v3"));
    assert_put_away(&bob, &reader, &shared.node).await;

    drop(shared.open);
    bob.shutdown().await;
    alice.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn member_doc_ticket_round_trips_through_verified_member_doc() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let reader = PrekeyBundle::mint_single_prekey(&mut OsRng);
    let shared = Shared::found(&alice, &reader, "Alice").await;
    let ticket = shared.ticket(&reader);

    let drawer = alice
        .drawers
        .create(big_cabinet_core::drawer::node::DocKind::everything(), false)
        .await
        .unwrap();
    let founder = alice.drawers.realm(drawer).await.unwrap().group;

    // Founder writes its own docTicket into its verified member doc.
    let member_doc = alice
        .drawers
        .write_member_doc_ticket(drawer, founder, "profile", ticket, vec![shared.node])
        .await
        .unwrap();
    assert_eq!(
        alice
            .drawers
            .resolve_member_doc(drawer, founder)
            .await
            .unwrap(),
        Some(member_doc)
    );
    let got = alice
        .drawers
        .follow_member_doc_ticket_within(
            drawer,
            founder,
            "profile",
            Reach::Fetch,
            Duration::from_secs(20),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, shared.doc);
    assert_eq!(read_title(&alice, &got).await.as_deref(), Some("Alice"));

    drop(shared.open);
    bob.shutdown().await;
    alice.shutdown().await;
}
