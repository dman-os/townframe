use super::*;
use crate::Native;
use crate::Selection;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::reference::ReferenceDocId;
use intxt_core::generic::Body;
use service_core_rs::ClientError;

mod race;

#[tokio::test]
async fn association_appends_a_clean_external_range_and_a_fixed_result() {
    let node = installed().await;
    let native = Native::new(node.caller());
    let (root, index) = native
        .create(super::super::title(), super::super::command("intxt"))
        .await
        .unwrap();
    let drawers = async || {
        node.caller()
            .call(ListDrawers { capability: None })
            .await
            .unwrap()
            .drawers
    };
    let view = drawers()
        .await
        .into_iter()
        .find(|row| row.drawer == root)
        .unwrap();
    let base = "1111111111111111111111111111111111111111";
    let tip = "2222222222222222222222222222222222222222";
    let entry = native
        .associate(
            &view,
            Selection::external(
                "example/review".into(),
                base.into(),
                tip.into(),
                Some("tested".into()),
            )
            .unwrap(),
            super::super::command("association"),
        )
        .await
        .unwrap();
    let ReferenceDocId::Concrete(projection) = entry.document() else {
        panic!("expected allocated projection");
    };
    let view = drawers()
        .await
        .into_iter()
        .find(|row| row.drawer == root)
        .unwrap();
    assert_eq!(view.docs.len(), 2);
    assert!(
        view.docs
            .iter()
            .any(|row| &row.doc == projection && row.kind == EntryKind::Shared)
    );
    let reader = node.caller();
    let capability = reader
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                drawers: [(
                    DocId::new(root.drawer.node().0),
                    DrawerReach::all_kinds(DrawerAccess::Read),
                )]
                .into(),
                ..DocScope::default()
            },
        })
        .await
        .unwrap()
        .capability_id;
    let body = read_datum(&node, &index, Body::ID, "main").await;
    let body: Body = serde_json::from_value(body).unwrap();
    assert_eq!(body.order.len(), 2);
    assert_eq!(body.order[0], entry);
    assert!(body.order[1].heads().is_empty());
    let result = node
        .caller()
        .call(ReadDatums {
            capability,
            doc_id: projection.clone(),
            at: At::Current,
            datums: None,
            optimistic: false,
        })
        .await
        .unwrap();
    let accepted = |key: &DatumKey| {
        let DatumRead::Accepted { value, .. } = &result.datums[key] else {
            panic!("not accepted: {:?}", result.datums[key]);
        };
        value
    };
    assert_eq!(result.datums.len(), 2);
    assert_eq!(
        accepted(entry.key()),
        &json!({"repository": "example/review", "base": base, "tip": tip})
    );
    let result = accepted(body.order[1].key());
    assert_eq!(result["text"], "tested");
    let revision =
        serde_json::from_value::<big_cabinet_core::DatumPin>(result["revision"].clone()).unwrap();
    let pinned = revision.location().reference();
    assert_eq!(pinned.key(), entry.key());
    assert!(!pinned.heads().is_empty());
    let prior = reader
        .call(ReadDatums {
            capability,
            doc_id: projection.clone(),
            at: At::Heads(pinned.heads().to_vec()),
            datums: None,
            optimistic: false,
        })
        .await
        .unwrap();
    assert_eq!(
        prior.datums.len(),
        1,
        "result did not exist when its target was pinned"
    );
    assert!(
        matches!(&prior.datums[entry.key()], DatumRead::Accepted { value, .. }
        if value == &json!({"repository": "example/review", "base": base, "tip": tip}))
    );
    // An explicit read of a real document outside the intxt is still not authorized.
    let source = drawers()
        .await
        .into_iter()
        .find(|row| row.drawer != root && row.docs.iter().any(|doc| &doc.doc == projection))
        .unwrap();
    let outside = reader
        .call(ReadDatums {
            capability,
            doc_id: source.drawer.descriptor,
            at: At::Current,
            datums: None,
            optimistic: false,
        })
        .await;
    assert!(
        matches!(outside, Err(ClientError::Method(DocsError::Denied))),
        "{outside:?}"
    );
    assert_eq!(source.docs.len(), 1);
    assert_eq!(source.docs[0].kind, EntryKind::Owned);
    node.stop().await;
}
