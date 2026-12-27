//! Fixtures for tests that boot a [`crate::NodeComposition`]: a schema repo for the notes they
//! create, drawers and notes made as the node's drawers actor does, and a `readDatums` call as a
//! micro makes it. Shared with the hosts' tests behind the `test-support` feature.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::DrawerId;
use big_cabinet_core::drawer::service::CreateDrawer;
use bytes::Bytes;
use clay_guest_session::egress::DispatchEgress;
use http_body_util::BodyExt;
use http_body_util::Full;
use method_core::Method as _;
use serde_json::Value;
use serde_json::json;
use service_utils_rs::RequestContext;

/// A vocabulary of no datum kinds.
pub fn no_schemas() -> Arc<big_cabinet::SchemaRepo> {
    Arc::new(big_cabinet::SchemaRepo::open(std::iter::empty()).unwrap())
}

/// A vocabulary of one datum kind, [`NOTE`].
pub fn note_schemas() -> Arc<big_cabinet::SchemaRepo> {
    Arc::new(
        big_cabinet::SchemaRepo::open([big_cabinet::SchemaRegistrationGroup::new(
            None,
            [big_cabinet::SchemaRegistration::new(
                NOTE,
                json!({
                    "lexicon": 1,
                    "id": NOTE,
                    "defs": {"main": {"type": "record", "key": "tid", "record": {
                        "type": "object",
                        "required": ["value"],
                        "properties": {"value": {"type": "string"}}
                    }}}
                }),
            )],
            Vec::new(),
        )])
        .unwrap(),
    )
}

pub const NOTE: &str = "org.example.note";

/// Creates a drawer of its own as the node's operator does, and returns its id as a [`DrawerId`]
/// (`DocId`).
pub async fn create_drawer(node: &big_node::BigNode, name: &str) -> DrawerId {
    let created = node
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(node.core.authority.root).metadata(),
            CreateDrawer {
                command: CommandId::try_from(format!("create-drawer-{name}")).unwrap(),
                capability: None,
                accepts: None,
            },
        )
        .await
        .unwrap();
    DrawerId::new(created.drawer.node().0)
}

/// Creates a note in `drawer` as the node's operator does, and returns its id.
pub async fn create_note(node: &big_node::BigNode, drawer: &DrawerId, text: &str) -> DocId {
    let placement = format!("drawer {drawer}");
    let capability = node
        .core
        .docs
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(node.core.authority.root).metadata(),
            MintDocCapability {
                capability: None,
                scope: DocScope {
                    create: BTreeSet::from([placement.clone()]),
                    ..DocScope::default()
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    node.core
        .docs
        .client
        .call(
            RequestContext::root(),
            CreateDoc {
                capability,
                command: CommandId::try_from(format!("create-{text}")).unwrap(),
                placement,
                datums: BTreeMap::from([(
                    format!("{NOTE}/main").parse::<DatumKey>().unwrap(),
                    json!({"$type": NOTE, "value": text}),
                )]),
            },
        )
        .await
        .unwrap()
        .doc_id
}

/// What a guest's `readDatums` is on the wire: a JSON `POST` to `dispatch.local` without any
/// capability (the host's [`crate::MicroEgress`] injects the micro's live document handle).
/// Returns the HTTP status and the JSON body.
pub async fn read_datums(egress: &Arc<dyn DispatchEgress>, doc_id: &DocId) -> (u16, Value) {
    let body = serde_json::to_vec(&json!({
        "docId": doc_id,
        "at": At::Current,
        "optimistic": false,
    }))
    .unwrap();
    let request = http::Request::post(format!(
        "http://dispatch.local/xrpc/{}",
        ReadDatums::XRPC.nsid
    ))
    .header(http::header::CONTENT_TYPE, "application/json")
    .body(
        Full::new(Bytes::from(body))
            .map_err(|never| match never {})
            .boxed_unsync(),
    )
    .unwrap();
    let response = egress.send(request).await;
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap())
}
