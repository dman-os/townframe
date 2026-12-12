//! Cabinet contract tests, failing on `54436865`: an allocation repeated under the idempotency key
//! of an attempt whose reply was lost answers with that attempt's result and allocates nothing.
//!
//! The key travels as the `Idempotency-Key` header because `CreateDrawer` and `PutDoc` have no
//! `command` field yet. Each operation gets its own key (`<key>.createDrawer`, `<key>.putDoc`), so a
//! ledger that refuses one id reused for a different operation does not refuse these.
use super::retries::LoseReply;
use super::*;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use std::cell::Cell;

const ALLOCATORS: [&str; 2] = [".createDrawer", ".putDoc"];

struct Keyed<H> {
    inner: H,
    key: &'static str,
}

impl<H: HttpTransport> HttpTransport for Keyed<H> {
    async fn send(&self, mut request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        if let Some(operation) = ALLOCATORS
            .iter()
            .find(|operation| request.path.ends_with(*operation))
        {
            request.headers.insert(
                service_core_rs::xrpc::IDEMPOTENCY_KEY_HEADER,
                format!("{}{operation}", self.key).parse().unwrap(),
            );
        }
        self.inner.send(request).await
    }
}

/// A caller whose `operation` succeeds on the node once and loses its reply, then one that does not.
fn attempts(
    node: &TestNode,
    key: &'static str,
    operation: &'static str,
) -> [Client<Xrpc<Keyed<LoseReply>>>; 2] {
    [Some(operation), None].map(|lose| {
        Client::new(Xrpc(Keyed {
            inner: LoseReply {
                node: node.caller(),
                once: Cell::new(lose),
            },
            key,
        }))
    })
}

async fn drawers(node: &TestNode) -> Vec<big_cabinet_core::drawer::views::DrawerView> {
    node.caller()
        .call(ListDrawers { capability: None })
        .await
        .unwrap()
        .drawers
}

fn create() -> CreateDrawer {
    CreateDrawer {
        capability: None,
        accepts: None,
    }
}

#[tokio::test]
async fn lost_allocation_reply_create_drawer() {
    let node = installed().await;
    let before = drawers(&node).await.len();
    let [lost, retry] = attempts(&node, "root", ".createDrawer");
    let first = lost.call(RequestContext::root(), create()).await;
    assert!(
        matches!(
            first,
            Err(ClientError::Transport {
                outcome_unknown: true,
                ..
            })
        ),
        "{first:?}"
    );
    assert_eq!(drawers(&node).await.len(), before + 1);
    let replayed = retry.call(RequestContext::root(), create()).await.unwrap();
    let after = drawers(&node).await;
    assert_eq!(
        after.len(),
        before + 1,
        "drawers after same-key replay of CreateDrawer"
    );
    assert!(after.iter().any(|view| view.drawer == replayed));
    node.stop().await;
}

#[tokio::test]
async fn lost_allocation_reply_put_doc() {
    let node = installed().await;
    let drawer = node.caller().call(create()).await.unwrap();
    let docs = async || {
        let all = drawers(&node).await;
        all.into_iter()
            .find(|view| view.drawer == drawer)
            .unwrap()
            .docs
    };
    let [lost, retry] = attempts(&node, "index", ".putDoc");
    // `put` mints a fresh host capability per attempt: the replay must not depend on the handle.
    let first = put(&lost, &drawer, None).await;
    assert!(
        matches!(first, Err(CreateError::AllocationUnknown(_))),
        "{first:?}"
    );
    assert_eq!(docs().await.len(), 1);
    let replayed = put(&retry, &drawer, None).await.unwrap();
    let after = docs().await;
    assert_eq!(after.len(), 1, "owned docs after same-key replay of PutDoc");
    assert_eq!(after[0].doc, replayed.doc);
    assert_eq!(after[0].kind, EntryKind::Owned);
    assert_eq!(replayed.kind, EntryKind::Owned);
    node.stop().await;
}

#[tokio::test]
async fn idempotency_key_reopens_one_intxt() {
    let node = installed().await;
    let before = drawers(&node).await.len();
    let attempt = |key: &'static str| {
        create_once(
            Keyed {
                inner: node.caller(),
                key,
            },
            title(),
            CommandId::try_from(format!("{key}.writeDatums")).unwrap(),
        )
    };
    let first = attempt("one").await.unwrap();
    let second = attempt("two").await.unwrap();
    assert_ne!(first.0.drawer, second.0.drawer);
    let again = attempt("one").await;
    assert_eq!(
        drawers(&node).await.len(),
        before + 2,
        "roots after repeating the first key; the repeat answered {again:?}"
    );
    assert_eq!(again.unwrap(), first);
    node.stop().await;
}
