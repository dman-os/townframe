//! Realm proxies across two nodes (ADR 073 section 7): the inviter admits the invitee's realm
//! group, never its identity individual, and the invitee's device writes under the drawer it names.

use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_hive::OpenOptions;
use keyhive_crypto::identifier::Identifier;

use super::harness::Cluster;
use super::harness::Topology;

/// Alice founds a drawer and invites Bob. Bob's node mints his realm proxy there and returns the
/// group, which Alice admits; Bob's device then writes a note into the drawer, and Alice reads it.
#[tokio::test(flavor = "multi_thread")]
async fn an_invitee_writes_through_its_own_realm_and_the_inviter_reads_it() {
    let mut cluster = Cluster::boot(&["alice", "bob"]).await;
    cluster.connect(Topology::Pair).await;
    let drawer = cluster.share_drawer(0, &[1]).await;
    // Bob's realm is admitted once Alice's graph and Bob's descriptor have met over the realm session
    cluster
        .until(async |cluster| cluster.follows(1, &drawer).await)
        .await;
    let note = cluster
        .create_note(1, &drawer, "written by bob's device")
        .await;
    cluster
        .note_is(0, &note, "main", "written by bob's device")
        .await;

    let (alice, bob) = (cluster.node(0), cluster.node(1));
    let alices = alice.core.drawers.drawers.realm(drawer.id()).await.unwrap();
    let bobs = bob.core.drawers.drawers.realm(drawer.id()).await.unwrap();
    assert_ne!(alices.group, bobs.group, "one realm per node and drawer");
    let bobs_identity = Identifier::from(bob.core.contact_card().await.id());
    for key in [bobs.steward, bobs.device] {
        assert_ne!(
            Identifier::from(key),
            bobs_identity,
            "a realm's keys are not the identity"
        );
    }

    // the drawer's Members hold Bob's group, not his identity individual or either of his keys
    cluster
        .until(async |_| {
            alice
                .core
                .drawers
                .drawers
                .listing()
                .standing(Identifier::from_bytes(bobs.group.0).unwrap(), drawer.id())
                .await
                .unwrap()
                == Some(Standing::Member {
                    level: MemberLevel::Edit,
                })
        })
        .await;
    let drawer_node = Identifier::from_bytes(drawer.id().node().0).unwrap();
    assert_eq!(
        alice
            .core
            .hive
            .agent_access_on(bobs_identity, drawer_node)
            .await,
        None,
        "Bob's identity individual stands nowhere in the drawer"
    );
    cluster.stop_all().await;
}

/// Two admitted members sync directly across their realm proxy devices even after the owner stops.
#[tokio::test(flavor = "multi_thread")]
async fn members_sync_directly_through_their_realms_while_the_owner_is_offline() {
    let mut cluster = Cluster::boot(&["alice", "bob", "carol"]).await;
    cluster.connect(Topology::Mesh).await;
    let drawer = cluster.share_drawer(0, &[1, 2]).await;
    cluster
        .until(async |cluster| {
            cluster.follows(1, &drawer).await && cluster.follows(2, &drawer).await
        })
        .await;

    cluster.stop(0).await;

    let note = cluster
        .create_note(1, &drawer, "written while alice is offline")
        .await;
    cluster
        .note_is(2, &note, "main", "written while alice is offline")
        .await;
    cluster.stop_all().await;
}

/// Two drawers shared from the same node stay isolated across separate realm proxies and sessions:
/// Bob cannot read or hold Carol's drawer, and Carol cannot read or hold Bob's.
#[tokio::test(flavor = "multi_thread")]
async fn two_drawers_on_the_same_nodes_stay_isolated_across_their_realms() {
    let mut cluster = Cluster::boot(&["alice", "bob", "carol"]).await;
    cluster.connect(Topology::Mesh).await;
    let drawer_ab = cluster.share_drawer(0, &[1]).await;
    let drawer_ac = cluster.share_drawer(0, &[2]).await;

    let note_ab = cluster.create_note(0, &drawer_ab, "only for bob").await;
    let note_ac = cluster.create_note(0, &drawer_ac, "only for carol").await;

    cluster.note_is(1, &note_ab, "main", "only for bob").await;
    cluster.note_is(2, &note_ac, "main", "only for carol").await;

    let alice = cluster.node(0);
    let realm_ab = alice
        .core
        .drawers
        .drawers
        .realm(drawer_ab.id())
        .await
        .unwrap();
    let realm_ac = alice
        .core
        .drawers
        .drawers
        .realm(drawer_ac.id())
        .await
        .unwrap();
    assert_ne!(realm_ab.group, realm_ac.group, "distinct realm groups");
    assert_ne!(realm_ab.steward, realm_ac.steward, "distinct stewards");
    assert_ne!(
        realm_ab.device, realm_ac.device,
        "distinct realm proxy devices"
    );

    assert!(cluster.read_note(1, &note_ac).await.is_none());
    assert!(cluster.read_note(2, &note_ab).await.is_none());

    let doc_ac = big_cabinet::hive::document_id(&note_ac).unwrap();
    let doc_ab = big_cabinet::hive::document_id(&note_ab).unwrap();
    assert!(
        !cluster
            .node(1)
            .core
            .hive
            .get_doc(&doc_ac, OpenOptions::default())
            .await
            .unwrap()
            .is_held()
            .await,
        "Bob must not hold ciphertext from Carol's drawer"
    );
    assert!(
        !cluster
            .node(2)
            .core
            .hive
            .get_doc(&doc_ab, OpenOptions::default())
            .await
            .unwrap()
            .is_held()
            .await,
        "Carol must not hold ciphertext from Bob's drawer"
    );
    cluster.stop_all().await;
}
