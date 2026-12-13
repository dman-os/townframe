//! Cabinet preflight for association. Supply a new, clean document, never the capture it describes.

use super::*;
use crate::Native;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use intxt_core::generic::Title;
use service_core_rs::ClientError;

#[tokio::test]
async fn clean_projection_can_stay_owned_elsewhere_and_readable_in_the_intxt() {
    let node = installed().await;
    let (capture, machine) = capture_drawer(&node).await;
    let originals = Recorder::new(node.caller(), capture, machine, "private".into())
        .record(&first_batch())
        .await
        .unwrap();
    let docs = &originals.worktrees["/repo"].docs;
    let worktree = doc(docs.worktree.as_deref().unwrap()).unwrap();
    let header = read_datum(&node, &worktree, work::Worktree::ID, "main").await;
    let private = [
        worktree,
        doc(docs.clone.as_deref().unwrap()).unwrap(),
        doc(docs.repo.as_deref().unwrap()).unwrap(),
        doc(header["opLogs"][0]["doc"].as_str().unwrap()).unwrap(),
        doc(originals.session.as_deref().unwrap()).unwrap(),
    ];

    let native = Native::new(node.caller());
    let (root, index) = native
        .create(super::super::title(), super::super::command("intxt"))
        .await
        .unwrap();
    let source = node
        .caller()
        .call(CreateDrawer {
            capability: None,
            accepts: None,
        })
        .await
        .unwrap();
    let projection = native.put(&source, None).await.unwrap();
    assert_eq!(
        (projection.kind, projection.listed),
        (EntryKind::Owned, true)
    );
    let writer = node
        .caller()
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                write: DocScope::read_all([projection.doc.clone()]),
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
            doc_id: projection.doc.clone(),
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
        read(projection.doc.clone(), At::Current).await,
        Err(ClientError::Method(DocsError::Denied))
    ));
    let supplied = native
        .put(&root, Some(projection.doc.clone()))
        .await
        .unwrap();
    assert_eq!(supplied.doc, projection.doc);
    assert_eq!((supplied.kind, supplied.listed), (EntryKind::Shared, true));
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
        assert!(entries.iter().any(|entry| entry.doc == projection.doc
            && entry.kind == kind
            && entry.state == EntryState::Listed));
    }
    assert!(listed(&root).iter().any(|entry| entry.doc == index));
    for (at, text) in [
        (At::Current, "next revision"),
        (At::Heads(first.heads), "selected revision"),
    ] {
        let accepted = read(projection.doc.clone(), at).await.unwrap().datums;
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
