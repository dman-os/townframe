//! A transport error after a successful allocation is not evidence that nothing was created.
use super::*;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use std::cell::Cell;
use std::rc::Rc;

/// Forwards every request, and loses the reply of the first one to `once` after the node answered it.
#[derive(Clone)]
struct LoseReply {
    node: NodeCaller,
    /// Shared by the clones the operator makes, so the reply is lost once, not once per clone.
    once: Rc<Cell<Option<&'static str>>>,
}

impl HttpTransport for LoseReply {
    async fn send(&self, request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        let lose = self
            .once
            .get()
            .is_some_and(|method| request.path.ends_with(method));
        let response = self.node.send(request).await?;
        if lose {
            assert!(response.status.is_success());
            self.once.set(None);
            return Err(HttpTransportError {
                message: "lost allocation reply".into(),
            });
        }
        Ok(response)
    }
}

#[tokio::test]
async fn lost_allocation_reply_stops_without_retrying() {
    let node = installed().await;
    for (operation, expected_docs) in [(".createDrawer", 0), (".putDoc", 1)] {
        let before = node
            .caller()
            .call(ListDrawers { capability: None })
            .await
            .unwrap();
        let transport = LoseReply {
            node: node.caller(),
            once: Rc::new(Cell::new(Some(operation))),
        };
        let result = Native::new(transport)
            .create(title(), command(operation))
            .await;
        assert!(
            matches!(result, Err(Error::AllocationUnknown(_))),
            "{result:?}"
        );
        let fresh = node.caller();
        let after = fresh.call(ListDrawers { capability: None }).await.unwrap();
        let mut new = after
            .drawers
            .iter()
            .filter(|v| !before.drawers.iter().any(|old| old.drawer == v.drawer));
        let root = new.next().unwrap();
        assert!(new.next().is_none());
        assert_eq!(root.docs.len(), expected_docs);
        assert!(root.docs.iter().all(|doc| doc.kind == EntryKind::Owned));
        assert_eq!(
            reader(fresh, &root.drawer).await.open(root).await.unwrap(),
            None
        );
    }
    // Neither partial root reads as an intxt.
    assert!(Native::new(node.caller()).list().await.unwrap().is_empty());
    node.stop().await;
}

#[tokio::test]
async fn different_idempotency_keys_allow_the_same_title() {
    let node = installed().await;
    let native = Native::new(node.caller());
    let first = native.create(title(), command("one")).await.unwrap();
    let second = native.create(title(), command("two")).await.unwrap();
    assert_ne!(first.0.drawer, second.0.drawer);
    assert_ne!(first.1, second.1);
    node.stop().await;
}

/// An install that loses a reply can be run again: it takes up what the node already has instead of
/// publishing the same records a second time under the next version.
#[tokio::test]
async fn install_after_a_lost_reply_publishes_the_records_once() {
    for operation in [".publishCartridgeVersion", ".installCartridge"] {
        let node = big_ndk_testing::node().boot().await;
        let transport = LoseReply {
            node: node.caller(),
            once: Rc::new(Cell::new(Some(operation))),
        };
        let lost = Native::new(transport).install().await;
        assert!(matches!(lost, Err(Error::Registry(_))), "{lost:?}");

        let native = Native::new(node.caller());
        let id = native.install().await.unwrap();
        let held = node
            .caller()
            .call(ListCartridges {})
            .await
            .unwrap()
            .cartridges
            .into_iter()
            .find(|record| record.id == id)
            .unwrap();
        assert_eq!(held.versions.len(), 1, "{operation}: {:?}", held.versions);
        native.create(title(), command(operation)).await.unwrap();
        node.stop().await;
    }
}
