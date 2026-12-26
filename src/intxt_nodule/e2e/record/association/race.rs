//! Real-node race at the boundary between reading the Body and appending to it.

use super::*;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_ndk_testing::NodeCaller;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use std::cell::RefCell;
use std::rc::Rc;

#[derive(Clone)]
struct ReorderDuringProjection {
    node: NodeCaller,
    reorder: Rc<RefCell<Option<WriteDatums>>>,
}

impl HttpTransport for ReorderDuringProjection {
    async fn send(&self, request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        if request.path.ends_with(".putDoc") {
            // The association already read the index. Now a separate operator command writes a
            // Body before the association tries to append to it.
            let reorder = self.reorder.borrow_mut().take();
            if let Some(reorder) = reorder {
                self.node.call(reorder).await.unwrap();
            }
        }
        self.node.send(request).await
    }
}

#[tokio::test]
async fn association_stale_body_does_not_overwrite() {
    let node = installed().await;
    let native = Native::new(node.caller());
    let (root, index) = native
        .create(
            super::super::super::title(),
            super::super::super::command("intxt"),
        )
        .await
        .unwrap();
    let view = node
        .caller()
        .call(ListDrawers { capability: None })
        .await
        .unwrap()
        .drawers
        .into_iter()
        .find(|row| row.drawer == root)
        .unwrap();
    let capability = node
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
    let key = DatumKey::from_text(Body::ID, "main").unwrap();
    let original = "dtxt:datum:self/org.example.intxt.title/main";
    let older = "dtxt:datum:self/org.example.intxt.title/other";
    let write = |value| WriteDatums {
        capability,
        command: None,
        drawer: root.drawer,
        doc_id: index.clone(),
        mode: WriteMode::AtCurrent,
        set: [(key.clone(), value)].into(),
        remove: Default::default(),
    };
    node.caller()
        .call(write(json!({"order": [original, older]})))
        .await
        .unwrap();
    let reordered = json!({"order": [older, original], "newerWriterMetadata": true});
    let interleave = ReorderDuringProjection {
        node: node.caller(),
        reorder: Rc::new(RefCell::new(Some(write(reordered.clone())))),
    };
    let failed = Native::new(interleave)
        .associate(
            &view,
            Selection::external(
                "example/review".into(),
                "1111111111111111111111111111111111111111".into(),
                "2222222222222222222222222222222222222222".into(),
                None,
            )
            .unwrap(),
            super::super::super::command("stale-append"),
        )
        .await;
    assert!(
        matches!(
            failed,
            Err(crate::Error::Docs(ClientError::Method(
                DocsError::Conflict { .. }
            )))
        ),
        "{failed:?}"
    );
    assert_eq!(read_datum(&node, &index, Body::ID, "main").await, reordered);
    node.stop().await;
}
