//! End-to-end tests for [`PrekeyBundle`], import-first registration, bundle export, and durable
//! frozen shared-custody lanes (`prekey_floor = 0`, ADR 077).

use std::sync::Arc;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyhive_sqlite::Kek;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::power::Power;
use rand08::SeedableRng as _;
use sqlite_rs::Database;
use sqlite_rs::SqliteDb as _;
use subduction_core::connection::test_utils::ChannelTransport;

use super::Client;
use super::Db;
use super::Node;
use super::Site;
use super::TestEmbedder;
use super::until;
use crate::BigHive;
use crate::Connection;
use crate::KeyUnavailable;
use crate::PrekeyBundle;
use crate::ServingNode;
use crate::keyhive_driver::Ref;
use crate::keyhive_driver::tests::world::peer;

fn seeded_rng(seed: u64) -> rand_chacha::ChaCha20Rng {
    rand_chacha::ChaCha20Rng::seed_from_u64(seed)
}

async fn stored_prekey_and_pair_counts(db: &Database, who: IndividualId) -> (usize, usize) {
    let store = SqliteKeyhiveStore::<Ref, Database>::new(db.clone(), who, Kek::new(1, [7; 32]));
    let reader = db.begin_read().await.expect("a read begins");
    let prekey_ops = store
        .session(&reader)
        .load_prekey_ops(who)
        .await
        .expect("prekey ops load");
    let pairs = store
        .session(&reader)
        .load_key_pairs()
        .await
        .expect("key pairs load");
    Database::end_read(reader).await.expect("a read ends");
    (prekey_ops.len(), pairs.len())
}

async fn hive_reads(hive: &Arc<BigHive<Db>>, doc: DocumentId, key: &'static str) -> bool {
    let handle = hive
        .get_doc(&doc, crate::OpenOptions::default())
        .await
        .unwrap();
    if !handle.is_held().await {
        return false;
    }
    matches!(
        handle
            .read(move |doc| {
                doc.get(ROOT, key)
                    .unwrap()
                    .map(|(value, _)| value.into_string().unwrap())
            })
            .await,
        Ok(Some(_))
    )
}

async fn link_holder(
    issuer: &Site,
    slot: usize,
    holder_hive: &BigHive<Db>,
    holder_node: &ServingNode<Db>,
    who: IndividualId,
) -> (Connection, Connection) {
    let holder_id: Identifier = who.into();
    let issuer_id = issuer.id(slot);
    issuer.hive.index_group_parts(&[holder_id]).await;
    holder_hive.index_group_parts(&[issuer_id]).await;
    issuer.hive.group_parts_ready().await;
    holder_hive.group_parts_ready().await;

    issuer.take(slot, holder_node.contact_card()).await;
    holder_hive
        .receive_keyhive_contact_card(who, issuer.nodes[slot].contact_card())
        .await
        .expect("holder takes issuer's card");

    let (ours, theirs) = ChannelTransport::pair();
    let (dialed, accepted) = tokio::join!(
        holder_node.connect(ours, Client::to(&issuer.nodes[slot], holder_id), issuer_id),
        issuer.nodes[slot].accept(
            issuer.nodes[slot].admit().unwrap(),
            theirs,
            Client::to(holder_node, issuer_id),
        ),
    );
    let (dialed, accepted) = (
        dialed.expect("holder dials"),
        accepted.expect("issuer accepts"),
    );
    assert_eq!(dialed.peer, issuer_id);
    assert_eq!(accepted.peer, holder_id);
    (dialed, accepted)
}

async fn unlink_holder(
    issuer: &Site,
    slot: usize,
    holder_node: &ServingNode<Db>,
    conns: (Connection, Connection),
) {
    holder_node.close_connection(&conns.0).await;
    issuer.nodes[slot].close_connection(&conns.1).await;
}

async fn open_frozen_holder(
    emb: &Arc<TestEmbedder>,
    bundle: &PrekeyBundle,
) -> (Arc<BigHive<Db>>, ServingNode<Db>) {
    let reader_id = bundle.individual_id();
    emb.put_seed(reader_id, bundle.seed_bytes());
    let hive = BigHive::open(Arc::clone(emb), Node::config()).await;
    assert_eq!(
        hive.register_imported_individual(bundle, true)
            .await
            .unwrap(),
        reader_id,
    );
    assert!(hive.is_frozen_individual(reader_id));
    assert_eq!(
        hive.local_keyhive_contact_card(reader_id).await,
        bundle.contact_card()
    );
    let node = hive.serve(reader_id).await.unwrap();
    (hive, node)
}

#[tokio::test]
async fn shared_frozen_prekey_bundle_syncs_across_holders_and_keeps_one_prekey_across_restart() {
    let mut rng = seeded_rng(77);
    let minted = PrekeyBundle::mint_single_prekey(&mut rng);
    let bundle = PrekeyBundle::from_bytes(&minted.to_bytes()).expect("bundle round-trips");
    let reader_id = bundle.individual_id();

    let issuer = Site::open(&[1]).await;
    assert!(!issuer.hive.is_frozen_individual(issuer.who[0]));
    issuer
        .hive
        .receive_keyhive_contact_card(issuer.who[0], &bundle.contact_card())
        .await
        .unwrap();
    let doc = issuer.create(0).await;
    issuer.grant(0, doc, reader_id.into(), Power::Read).await;
    issuer.write(0, doc, "initial").await;

    let (emb_a, emb_b) = (TestEmbedder::new().await, TestEmbedder::new().await);

    // Missing seed in the embedder leaves nothing written or frozen.
    let probe = BigHive::open(Arc::clone(&emb_a), Node::config()).await;
    assert_eq!(
        probe.register_imported_individual(&bundle, true).await,
        Err(KeyUnavailable),
    );
    assert!(!probe.is_frozen_individual(reader_id));
    assert!(
        SqliteKeyhiveStore::<Ref, Database>::registered_individuals(&emb_a.database())
            .await
            .unwrap()
            .is_empty()
    );
    probe.shutdown().await;

    let (hive_a, node_a) = open_frozen_holder(&emb_a, &bundle).await;
    // Idempotent second import on the same hive.
    assert_eq!(
        hive_a
            .register_imported_individual(&bundle, true)
            .await
            .unwrap(),
        reader_id,
    );
    let (hive_b, node_b) = open_frozen_holder(&emb_b, &bundle).await;

    let conns_a = link_holder(&issuer, 0, &hive_a, &node_a, reader_id).await;
    until("holder_a decrypts initial write", async || {
        hive_reads(&hive_a, doc, "initial").await
    })
    .await;
    unlink_holder(&issuer, 0, &node_a, conns_a).await;

    let conns_b = link_holder(&issuer, 0, &hive_b, &node_b, reader_id).await;
    until("holder_b decrypts initial write", async || {
        hive_reads(&hive_b, doc, "initial").await
    })
    .await;
    unlink_holder(&issuer, 0, &node_b, conns_b).await;

    // Locked operations on both holders' lanes would piggyback a prekey refill if not frozen.
    hive_a
        .create_group_with_parents(reader_id, Vec::new())
        .await
        .unwrap();
    hive_b
        .create_group_with_parents(reader_id, Vec::new())
        .await
        .unwrap();
    node_a.settled().await;
    node_b.settled().await;

    assert_eq!(
        stored_prekey_and_pair_counts(&emb_a.database(), reader_id)
            .await
            .0,
        1,
    );
    assert_eq!(
        stored_prekey_and_pair_counts(&emb_b.database(), reader_id)
            .await
            .0,
        1,
    );

    // Restart holder_a on the same SQLite database without re-importing the bundle.
    node_a.shutdown().await;
    hive_a.shutdown().await;
    let hive_a = BigHive::open(Arc::clone(&emb_a), Node::config()).await;
    assert!(
        hive_a.is_frozen_individual(reader_id),
        "frozen lane state must reload from hive_frozen_individual on restart"
    );
    let node_a = hive_a.serve(reader_id).await.unwrap();
    hive_a
        .create_group_with_parents(reader_id, Vec::new())
        .await
        .unwrap();

    // Rotate doc's CGKA epoch by granting a third peer, then write again so both holders decrypt
    // the new epoch under the still-un-diverged single prekey.
    let outsider = peer().await;
    issuer
        .hive
        .receive_keyhive_contact_card(issuer.who[0], &outsider.get_existing_contact_card().await)
        .await
        .unwrap();
    issuer
        .grant(0, doc, outsider.id().into(), Power::Read)
        .await;
    issuer.write(0, doc, "after_restart").await;

    let conns_a = link_holder(&issuer, 0, &hive_a, &node_a, reader_id).await;
    until(
        "restarted holder_a decrypts post-restart write",
        async || hive_reads(&hive_a, doc, "after_restart").await,
    )
    .await;
    unlink_holder(&issuer, 0, &node_a, conns_a).await;

    let conns_b = link_holder(&issuer, 0, &hive_b, &node_b, reader_id).await;
    until("holder_b decrypts post-restart write", async || {
        hive_reads(&hive_b, doc, "after_restart").await
    })
    .await;
    unlink_holder(&issuer, 0, &node_b, conns_b).await;

    node_a.settled().await;
    node_b.settled().await;
    assert_eq!(
        stored_prekey_and_pair_counts(&emb_a.database(), reader_id)
            .await
            .0,
        1,
    );
    assert_eq!(
        stored_prekey_and_pair_counts(&emb_b.database(), reader_id)
            .await
            .0,
        1,
    );
    assert_eq!(
        hive_a.export_prekey_bundle(reader_id).await.unwrap(),
        bundle
    );

    node_a.shutdown().await;
    hive_a.shutdown().await;
    node_b.shutdown().await;
    hive_b.shutdown().await;
    issuer.shutdown().await;
}

#[tokio::test]
async fn unfrozen_import_refills_and_export_prekey_bundle_excludes_cgka_leaf_keys() {
    let mut rng = seeded_rng(88);
    let unfrozen = PrekeyBundle::mint_single_prekey(&mut rng);
    let unfrozen_id = unfrozen.individual_id();

    let emb = TestEmbedder::new().await;
    let hive = BigHive::open(Arc::clone(&emb), Node::config()).await;
    emb.put_seed(unfrozen_id, unfrozen.seed_bytes());
    hive.register_imported_individual(&unfrozen, false)
        .await
        .unwrap();
    assert!(!hive.is_frozen_individual(unfrozen_id));

    // Positive control: under the exact same Node::config() (`prekey_floor = 8`), `frozen = false`
    // refills the 1-prekey individual up to the floor once its lane starts.
    drop(hive.local_keyhive_contact_card(unfrozen_id).await);
    let floor = Node::config().keyhive.boundary.prekey_floor;
    until(
        "unfrozen lane refills prekeys to prekey_floor",
        async || {
            stored_prekey_and_pair_counts(&emb.database(), unfrozen_id)
                .await
                .0
                >= floor
        },
    )
    .await;

    // Adding a second CGKA member and editing rotates `unfrozen_id`'s CGKA leaf, storing a new
    // leaf `(ShareKey, ShareSecretKey)` pair in `kh_key_pair` that is not a prekey.
    let usher = PrekeyBundle::mint_single_prekey(&mut rng);
    let usher_id = usher.individual_id();
    hive.receive_keyhive_contact_card(unfrozen_id, &usher.contact_card())
        .await
        .unwrap();
    let doc = hive
        .create_doc(unfrozen_id, crate::NewDoc::default())
        .await
        .unwrap();
    hive.grant_doc_access(unfrozen_id, doc, usher_id.into(), Power::Read)
        .await
        .unwrap();
    let handle = hive
        .get_doc(&doc, crate::OpenOptions::default())
        .await
        .unwrap();
    handle
        .edit(
            unfrozen_id,
            crate::DocEdit::plain(|tx| tx.put(ROOT, "k", "v")),
        )
        .await
        .unwrap();
    drop(handle);

    let (prekey_ops_len, total_pairs_len) =
        stored_prekey_and_pair_counts(&emb.database(), unfrozen_id).await;
    assert!(
        total_pairs_len > prekey_ops_len,
        "kh_key_pair holds CGKA leaf keys in addition to prekeys ({total_pairs_len} <= {prekey_ops_len})"
    );

    let exported = hive.export_prekey_bundle(unfrozen_id).await.unwrap();
    assert_eq!(exported.individual_id(), unfrozen_id);
    assert_eq!(exported.seed_bytes(), unfrozen.seed_bytes());
    assert_eq!(exported.key_pairs_vec().len(), prekey_ops_len);
    assert_eq!(
        PrekeyBundle::from_bytes(&exported.to_bytes()).unwrap(),
        exported
    );

    let emb2 = TestEmbedder::new().await;
    let hive2 = BigHive::open(Arc::clone(&emb2), Node::config()).await;
    emb2.put_seed(unfrozen_id, exported.seed_bytes());
    hive2
        .register_imported_individual(&exported, true)
        .await
        .unwrap();
    assert_eq!(
        hive2.local_keyhive_contact_card(unfrozen_id).await,
        exported.contact_card()
    );

    // Importing `usher` when `kh_prekey_op` already holds its public ContactCard still stores its
    // secret key pairs, registers it, and freezes it.
    emb.put_seed(usher_id, usher.seed_bytes());
    hive.register_imported_individual(&usher, true)
        .await
        .unwrap();
    assert!(hive.is_frozen_individual(usher_id));
    assert_eq!(hive.export_prekey_bundle(usher_id).await.unwrap(), usher);

    emb.remove_seed(usher_id);
    assert_eq!(
        hive.export_prekey_bundle(usher_id).await,
        Err(KeyUnavailable)
    );

    hive2.shutdown().await;
    hive.shutdown().await;
}
