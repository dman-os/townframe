//! Local removal cut: the second edit is signed but not yet committed. This does not
//! exercise a remote commit arriving late or a subsequent re-grant to the same signer.

use std::collections::BTreeSet;
use std::convert::Infallible;

use automerge::Automerge;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_hive::coordinator::PlanError;
use keyline::power::Power;

use super::identifier;
use crate::doc::ClaimHistoryResult;
use crate::doc::HistoryBudget;
use crate::doc::gate::Gate;
use crate::doc::gate::Verdict;
use crate::doc::reconstruct_current_claims;
use crate::hive::doc_id;
use crate::keyline_drawers::access::editor_fixture;
use crate::keyline_drawers::signed;

#[tokio::test(flavor = "multi_thread")]
async fn removing_a_curator_keeps_the_signed_entry_but_refuses_a_prepared_removal() {
    let (hive, _, drawers, owner) = editor_fixture().await;
    let editor = drawers.realm(owner.reference().drawer).await.unwrap();
    let proxy = identifier(editor.group);
    owner.add_curator(proxy).await.unwrap();
    let roster = owner.verified_roster_source().await.unwrap().unwrap();
    let source = doc_id(roster);
    let device = editor.device;
    let entry = |target| {
        let key =
            DatumKey::from_text(DrawerDocEntry::ID, DocId::new([target; 32]).to_string()).unwrap();
        let value = serde_json::to_value(DrawerDocEntry::new(DrawerAccess::Read)).unwrap();
        (key, value)
    };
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
    owner.remove_curator(proxy).await.unwrap();
    assert_eq!(
        hive.standing(roster.into(), &[device.into()]).await,
        [Some(Power::Read)]
    );
    assert_eq!(
        hive.standing(identifier(editor.drawer.node()), &[device.into()])
            .await,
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
