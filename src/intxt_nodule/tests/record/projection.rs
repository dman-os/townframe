//! Cabinet preflight for association. Supply a new, clean document, never the capture it describes.

use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use intxt_core::generic::Title;
use service_core_rs::ClientError;

use super::*;
use crate::Native;

#[tokio::test]
async fn clean_projection_can_stay_owned_elsewhere_and_readable_in_the_intxt() {
    let node = installed().await;
    let private = captured_private_ids(&node).await;

    let native = Native::new(node.caller());
    let (root, index) = native
        .create(crate::tests::title(), crate::tests::command("intxt"))
        .await
        .unwrap();
    let source = node
        .caller()
        .call(CreateDrawer {
            command: crate::tests::command("source"),
            capability: None,
            accepts: None,
        })
        .await
        .unwrap();
    let projection = native
        .found(
            &source,
            crate::tests::command("projection"),
            Default::default(),
        )
        .await
        .unwrap();
    let writer = node
        .caller()
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                write: DocScope::read_all([projection.doc_id.clone()]),
                ..DocScope::default()
            },
        })
        .await
        .unwrap()
        .capability_id;
    let key = DatumKey::from_text(Title::ID, "main").unwrap();
    // An existing admitted datum keeps this probe independent of the projection's future schema.
    let operator = node.caller();
    let write = |text: &str| {
        operator.call(WriteDatums {
            capability: writer,
            command: None,
            drawer: source.drawer,
            doc_id: projection.doc_id.clone(),
            mode: WriteMode::AtCurrent,
            set: [(key.clone(), json!({"title": text}))].into(),
            remove: Default::default(),
        })
    };
    let first = write("selected revision").await.unwrap();

    let fresh = node.caller();
    let reader = fresh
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
    let read = |id: DocId, at| {
        fresh.call(ReadDatums {
            capability: reader,
            doc_id: id,
            at,
            datums: None,
            optimistic: false,
        })
    };
    assert!(matches!(
        read(projection.doc_id.clone(), At::Current).await,
        Err(ClientError::Method(DocsError::Denied))
    ));
    let supplied = native
        .share(&source, &root, projection.doc_id.clone())
        .await
        .unwrap();
    assert_eq!(supplied.doc, projection.doc_id);
    assert_eq!(supplied.kind, EntryKind::Shared);
    write("next revision").await.unwrap();

    let drawers = fresh.call(ListDrawers { capability: None }).await.unwrap();
    let listed = |drawer: &_| {
        &drawers
            .drawers
            .iter()
            .find(|view| &view.drawer == drawer)
            .unwrap()
            .docs
    };
    for (drawer, kind) in [(&source, EntryKind::Owned), (&root, EntryKind::Shared)] {
        let entries = listed(drawer);
        assert_eq!(entries.len(), if drawer == &source { 1 } else { 2 });
        assert!(entries.iter().any(|entry| entry.doc == projection.doc_id
            && entry.kind == kind
            && entry.state == EntryState::Listed));
    }
    assert!(listed(&root).iter().any(|entry| entry.doc == index));
    for (at, text) in [
        (At::Current, "next revision"),
        (At::Heads(first.heads), "selected revision"),
    ] {
        let accepted = read(projection.doc_id.clone(), at).await.unwrap().datums;
        assert_eq!(accepted.len(), 1, "all reader-visible datums: {accepted:?}");
        assert!(
            matches!(accepted.get(&key), Some(DatumRead::Accepted { value, .. })
            if value == &json!({"title": text})),
            "{accepted:?}"
        );
    }
    for id in private {
        let result = read(id.clone(), At::Current).await;
        assert!(
            matches!(result, Err(ClientError::Method(DocsError::Denied))),
            "{id}: {result:?}"
        );
    }
    node.stop().await;
}
