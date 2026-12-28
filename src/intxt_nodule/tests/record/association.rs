use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::service::ChangeListing;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListingChange;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::reference::ReferenceDocId;
use intxt_core::generic::Body;
use intxt_core::work::GitCommitEntry;
use service_core_rs::ClientError;

use super::*;
use crate::Native;
use crate::Selection;

mod lost_reply;
mod race;

async fn regroup_body(
    node: &TestNode,
    drawer: big_cabinet_core::drawer::node::DrawerId,
    index: &DocId,
    entry: &big_cabinet_core::DatumReference,
) -> (Body, Value, Value) {
    let body: Body =
        serde_json::from_value(read_datum(node, index, Body::ID, "main").await).unwrap();
    assert_eq!(body.order.len(), 2);
    assert_eq!(&body.order[0], entry);
    assert!(body.order[1].heads().is_empty());
    let group_key = DatumKey::from_text(Body::ID, "review").unwrap();
    let group = big_cabinet_core::DatumReference::new(ReferenceDocId::SelfDoc, group_key.clone());
    let outer = json!({"order": [group]});
    let nested = serde_json::to_value(&body).unwrap();
    let writer = node
        .caller()
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                write: DocScope::read_all([index.clone()]),
                ..DocScope::default()
            },
        })
        .await
        .unwrap()
        .capability_id;
    node.caller()
        .call(WriteDatums {
            capability: writer,
            command: None,
            drawer,
            doc_id: index.clone(),
            mode: WriteMode::AtCurrent,
            set: [
                (
                    DatumKey::from_text(Body::ID, "main").unwrap(),
                    outer.clone(),
                ),
                (group_key, nested.clone()),
            ]
            .into(),
            remove: Default::default(),
        })
        .await
        .unwrap();
    (body, outer, nested)
}

#[tokio::test]
async fn association_appends_a_clean_external_range_and_a_fixed_result() {
    let node = installed().await;
    let private = captured_private_ids(&node).await;
    let native = Native::new(node.caller());
    let (root, index) = native
        .create(crate::tests::title(), crate::tests::command("intxt"))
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
    let association = native
        .associate(
            &view,
            Selection::external(
                "example/review".into(),
                base.into(),
                tip.into(),
                Some("tested".into()),
            )
            .unwrap(),
            crate::tests::command("association"),
        )
        .await
        .unwrap();
    let entry = association.entry.clone();
    let ReferenceDocId::Concrete(projection) = entry.document() else {
        panic!("expected allocated projection");
    };
    let (body, outer, nested) = regroup_body(&node, root.drawer, &index, &entry).await;
    let next = "3333333333333333333333333333333333333333";
    let expected = GitCommitEntry {
        repository: Some("example/review".into()),
        base: Some(base.into()),
        tip: tip.into(),
        pack: None,
        patch: None,
        extra: Default::default(),
    };
    let advance = async |label| {
        Native::new(node.caller())
            .advance_association(
                root.drawer,
                &association,
                &expected,
                next,
                crate::tests::command(label),
            )
            .await
    };
    let lost = Native::new(lost_reply::LoseWriteReply::new(node.caller()))
        .advance_association(
            root.drawer,
            &association,
            &expected,
            next,
            crate::tests::command("advance"),
        )
        .await;
    assert!(
        matches!(
            lost,
            Err(crate::Error::Docs(ClientError::Transport {
                outcome_unknown: true,
                ..
            }))
        ),
        "{lost:?}"
    );
    // A restarted caller still has the old cursor. Reconciliation does not rewrite the Body.
    advance("advance").await.unwrap();
    assert!(
        Native::new(node.caller())
            .advance_association(
                root.drawer,
                &association,
                &expected,
                "4444444444444444444444444444444444444444",
                crate::tests::command("stale")
            )
            .await
            .is_err()
    );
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
    assert_eq!(read_datum(&node, &index, Body::ID, "main").await, outer);
    assert_eq!(read_datum(&node, &index, Body::ID, "review").await, nested);
    for id in private {
        let denied = reader
            .call(ReadDatums {
                capability,
                doc_id: id.clone(),
                at: At::Current,
                datums: None,
                optimistic: false,
            })
            .await;
        assert!(
            matches!(denied, Err(ClientError::Method(DocsError::Denied))),
            "{id}: {denied:?}"
        );
    }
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
        &json!({"repository": "example/review", "base": base, "tip": next})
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
    let host = node
        .caller()
        .call(MintHostCapability {
            capability: None,
            scope: HostScope {
                drawers: [(root.drawer, DrawerAccess::Admin)].into(),
                ..HostScope::default()
            },
            rights: Rights::USE,
            subject: None,
        })
        .await
        .unwrap()
        .capability_id;
    node.caller()
        .call(ChangeListing {
            capability: host,
            drawer: root.clone(),
            change: ListingChange::Delist {
                doc: projection.clone(),
            },
        })
        .await
        .unwrap();
    let mut expected = expected;
    expected.tip = next.into();
    assert!(matches!(
        native
            .advance_association(
                root.drawer,
                &association,
                &expected,
                "4444444444444444444444444444444444444444",
                crate::tests::command("delisted")
            )
            .await,
        Err(crate::Error::AssociationChanged)
    ));
    let after_delist = read_datum(&node, projection, GitCommitEntry::ID, "main").await;
    assert_eq!(after_delist["tip"], next);
    node.stop().await;
}
