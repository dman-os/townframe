//! Realm proxies across two nodes (ADR 073 section 7): the inviter admits the invitee's realm
//! group, never its identity individual, and the invitee's device writes under the drawer it names.

use super::harness::Cluster;
use super::harness::Topology;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use keyhive_crypto::identifier::Identifier;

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
