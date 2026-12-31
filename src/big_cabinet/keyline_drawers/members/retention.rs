//! Curator removal cuts: a prepared local edit versus a remote commit unseen by the
//! owner. Re-granting Edit to the same author reapplies both additions and deletions.

use std::collections::BTreeSet;
use std::convert::Infallible;

use automerge::Automerge;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::service::AssignableRole;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_hive::OpenOptions;
use big_hive::SyncDocReceipt;
use big_hive::coordinator::PlanError;
use keyhive_core::principal::individual::id::IndividualId;
use keyline::power::Power;

use super::identifier;
use crate::doc::ClaimHistoryResult;
use crate::doc::HistoryBudget;
use crate::doc::gate::Gate;
use crate::doc::gate::Verdict;
use crate::doc::reconstruct_current_claims;
use crate::hive::doc_id;
use crate::keyline_drawers::access::editor_fixture;
use crate::keyline_drawers::invites::InviteNetwork;
use crate::keyline_drawers::invites::tests::Mesh;
use crate::keyline_drawers::invites::tests::MeshEndpoint;
use crate::keyline_drawers::invites::tests::Site;
use crate::keyline_drawers::signed;

fn entry(target: u8) -> (DatumKey, serde_json::Value) {
    let key =
        DatumKey::from_text(DrawerDocEntry::ID, DocId::new([target; 32]).to_string()).unwrap();
    let value = serde_json::to_value(DrawerDocEntry::listed()).unwrap();
    (key, value)
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_a_curator_keeps_the_signed_entry_but_refuses_a_prepared_removal() {
    let (hive, _, drawers, mut owner) = editor_fixture().await;
    let editor = drawers.realm(owner.drawer()).await.unwrap();
    let proxy = identifier(editor.group);
    owner
        .admit(proxy, KnownInviteGrantRole::Curator)
        .await
        .unwrap();
    let roster = owner.verified_roster_source().await.unwrap();
    let source = doc_id(roster);
    let device = editor.device;
    let (key, value) = entry(42);
    signed::edit(&hive, device, &source, vec![(key.clone(), value)])
        .await
        .unwrap();
    let (handle, removal) = signed::prepare_as::<Infallible>(
        &hive,
        device,
        device,
        &source,
        vec![],
        BTreeSet::from([key.clone()]),
    )
    .await
    .unwrap()
    .expect("the curator signed a removal of an existing entry");

    // Check the signature introduction, not just the projected value: an owner
    // re-signing the same bytes must not pass as retention of the curator's work.
    let inspect = move |doc: &Automerge| {
        let heads = doc.get_heads();
        let verdict = Gate::new(doc, &heads).verify(&key);
        assert!(
            matches!(
                verdict,
                Verdict::Accepted {
                    native: Some(_),
                    ..
                }
            ),
            "{verdict:?}"
        );
        let claims =
            reconstruct_current_claims(doc, &key, &heads, HistoryBudget::default()).unwrap();
        let [entry] = claims.as_slice() else {
            panic!("expected one current signature: {claims:?}");
        };
        let ClaimHistoryResult::Accepted(claim) = &entry.result else {
            panic!("{entry:?}");
        };
        assert_eq!(claim.actor_public_key.as_bytes(), &device.to_bytes());
        assert_eq!(claim.claim.origin_document, source);
        (heads, verdict)
    };
    let (cut, accepted) = handle.read(inspect.clone()).await.unwrap();
    owner
        .set_role(proxy, AssignableRole::MemberEdit, None)
        .await
        .unwrap();
    assert_eq!(
        hive.standing(roster.into(), &[device.into()]).await,
        [Some(Power::Read)]
    );
    assert_eq!(
        hive.standing(owner.node(), &[device.into()]).await,
        [Some(Power::Edit)]
    );
    let (after, retained) = handle.read(inspect.clone()).await.unwrap();
    assert_eq!(after, cut, "the prepared edit still has its exact base");
    assert_eq!(retained, accepted);
    assert!(matches!(
        handle.edit(device, removal).await,
        Err(PlanError::Denied { .. })
    ));

    // Verify again at a descendant, after the surviving writer commits under
    // the new membership. The old introduction must still cover the first slot.
    signed::edit(
        &hive,
        owner.acting().device,
        &doc_id(roster),
        vec![entry(43)],
    )
    .await
    .unwrap();
    let (advanced, retained) = handle.read(inspect).await.unwrap();
    assert_ne!(advanced, cut);
    assert_eq!(retained, accepted);
    drop((handle, drawers, owner));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_a_remote_curator_withholds_the_offline_commit_only_until_regrant() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let drawer = alice
        .drawers
        .create(DocKind::everything(), /*realm_default*/ false)
        .await
        .unwrap();
    let mut owner = alice.drawers.open_drawer(drawer).await.unwrap();
    let offer = bob.drawers.prepare_admission(drawer).await.unwrap();
    let proxy = identifier(offer.group);
    let steward = owner.acting().steward;
    let a = owner.acting().device;
    let b = offer.card.id();
    let local = &alice.test.hive;
    let remote = &bob.test.hive;
    local
        .receive_keyhive_contact_card(steward, &offer.card)
        .await
        .unwrap();
    local
        .welcome_keyhive_events(steward, proxy, b.into(), &offer.proof)
        .await
        .unwrap();
    // Keep a separate read path so removal cannot explain a missing edit by a refused pull.
    owner
        .admit(proxy, KnownInviteGrantRole::MemberRead)
        .await
        .unwrap();
    owner
        .admit(proxy, KnownInviteGrantRole::Curator)
        .await
        .unwrap();
    let roster = owner.verified_roster_source().await.unwrap();
    let source = doc_id(roster);
    let card = local.local_keyhive_contact_card(a).await.to_bytes();
    let connect = async || {
        bob.endpoint
            .connect_individual(
                &[MeshEndpoint::addr(alice.endpoint.site)],
                GroupKey(b.to_bytes()),
                &card,
            )
            .await
            .unwrap();
    };
    let pull = async |site: &Site, by: IndividualId, peer: IndividualId| {
        let hive = &site.test.hive;
        hive.sync_keyhive_with_peer(by, peer.into()).await.unwrap();
        assert_eq!(
            hive.sync_doc_with_peer(by, roster, peer.into())
                .await
                .unwrap(),
            SyncDocReceipt::Applied
        );
    };
    connect().await;
    pull(&bob, b, a).await;
    let here = local
        .get_doc(&roster, OpenOptions::default())
        .await
        .unwrap();
    let there = remote
        .get_doc(&roster, OpenOptions::default())
        .await
        .unwrap();
    let first = entry(42);
    let late = entry(43);
    let (seen, unseen) = (first.0.clone(), late.0.clone());
    let remove = BTreeSet::from([seen.clone()]);
    let inspect = move |doc: &Automerge| {
        let heads = doc.get_heads();
        let gate = Gate::new(doc, &heads);
        let slots = [gate.verify(&seen), gate.verify(&unseen)];
        (heads, slots)
    };
    signed::edit(remote, b, &source, vec![first]).await.unwrap();
    let cut = there.read(inspect.clone()).await.unwrap();
    let (heads, [accepted, absent]) = &cut;
    assert!(matches!(
        accepted,
        Verdict::Accepted { native: Some(_), datum_heads, .. } if datum_heads == heads
    ));
    assert!(matches!(
        absent,
        Verdict::Accepted { native: None, datum_heads, .. } if datum_heads.is_empty()
    ));
    pull(&alice, a, b).await;
    assert_eq!(here.read(inspect.clone()).await.unwrap(), cut);

    // Bob already applied the offline edit when he learns of removal. His worker must
    // retract it and later reapply it without a fresh roster write in either direction.
    let index = bob.drawers.datum_set();
    let projected = async |target: u8| {
        let expected = std::collections::BTreeMap::from([(
            entry(target).0,
            crate::index::datum_set::RosterEntry {
                listed: true,
                removed: false,
            },
        )]);
        let mut settled = index.subscribe_settled();
        let observe = async {
            while index.roster_entries(&source).await.unwrap() != expected {
                settled.changed().await.unwrap();
            }
        };
        if tokio::time::timeout(std::time::Duration::from_secs(10), observe)
            .await
            .is_err()
        {
            panic!(
                "expected target {target}, got {:?}, live heads: {:?}, worker position: {:?}",
                index.roster_entries(&source).await.unwrap(),
                there.read(Automerge::get_heads).await.unwrap(),
                index.source_revision().await
            );
        }
    };
    let check = async {
        projected(42).await;
        bob.endpoint.unserve(b).await;
        let (handle, edit) =
            signed::prepare_as::<Infallible>(remote, b, b, &source, vec![late], remove)
                .await
                .unwrap()
                .unwrap();
        handle.edit(b, edit).await.unwrap();
        drop(handle);
        let offline = there.read(inspect.clone()).await.unwrap();
        let (offline_heads, [removed, added]) = &offline;
        assert_ne!(offline_heads, heads);
        // Unlike a never-written slot, a signed deletion has a signature at the new head.
        assert!(matches!(
            removed,
            Verdict::Accepted { native: None, datum_heads, .. } if datum_heads == offline_heads
        ));
        assert!(matches!(
            added,
            Verdict::Accepted { native: Some(_), datum_heads, .. } if datum_heads == offline_heads
        ));
        assert_eq!(here.read(inspect.clone()).await.unwrap(), cut);
        projected(43).await;
        owner
            .set_role(proxy, AssignableRole::MemberEdit, None)
            .await
            .unwrap();
        assert_eq!(
            local.standing(roster.into(), &[b.into()]).await,
            [Some(Power::Read)]
        );
        assert_eq!(here.read(inspect.clone()).await.unwrap(), cut);
        let before = local.doc_head_state(&roster).await.unwrap().tree_rev;

        bob.endpoint.serve(b).await;
        connect().await;
        pull(&alice, a, b).await;
        pull(&bob, b, a).await;
        assert_eq!(
            remote.standing(roster.into(), &[b.into()]).await,
            [Some(Power::Read)]
        );
        // Bob's offline commit is the only new content since the owner last pulled.
        // Compare applied heads and signed slots separately from storage progress.
        assert!(
            local.doc_head_state(&roster).await.unwrap().tree_rev > before,
            "the owner's stored roster must advance past the removal cut"
        );
        assert_eq!(here.read(inspect.clone()).await.unwrap(), cut);
        assert_eq!(there.read(inspect.clone()).await.unwrap(), cut);
        projected(42).await;

        // Restoring Edit to the same device reapplies its original deletion and addition.
        // No one writes a new roster change: Gate must see the same signed heads.
        owner
            .admit(proxy, KnownInviteGrantRole::Curator)
            .await
            .unwrap();
        pull(&bob, b, a).await;
        pull(&alice, a, b).await;
        assert_eq!(
            remote.standing(roster.into(), &[b.into()]).await,
            [Some(Power::Edit)]
        );
        assert_eq!(here.read(inspect.clone()).await.unwrap(), offline);
        assert_eq!(there.read(inspect).await.unwrap(), offline);
        projected(43).await;
    };
    index
        .run_until(
            std::sync::Arc::clone(remote),
            std::num::NonZeroUsize::MIN,
            check,
            &mut None,
        )
        .await
        .unwrap();
    drop((here, there, owner));
    bob.shutdown().await;
    alice.shutdown().await;
    mesh.shutdown().await;
}
