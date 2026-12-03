//! The page's side of the port: a client of the node it shares a browser with, over the
//! message-port transport (`service_port_rs`), and one scenario that shows it works end to end.
//!
//! The page holds typed clients (`Client<DispatchProtocol>`, `Client<DocsProtocol>`) over
//! [`MessagePortTransport`](service_port_rs::MessagePortTransport): the service protocol a native
//! client speaks over a socket, with no browser-specific API.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsProtocol;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_node_core::GetNodeInfo;
use big_node_core::NodeInfo;
use method_core::Method;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::Transport;
use service_client_core_rs::xrpc::HttpTransport as _;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::encode_request;
use service_core_rs::HttpMetadata;
use service_utils_rs::RequestContext;
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::node::NOTE;

fn failure(error: impl std::fmt::Debug) -> JsError {
    JsError::new(&format!("{error:?}"))
}

/// Runs the page's scenario against the node at the other end of `port` and returns the steps it
/// passed as a JSON array of strings: the node's facts asked as a client does, then a document
/// created in the node's default drawer and read back.
#[wasm_bindgen]
pub async fn page_scenario(port: web_sys::MessagePort) -> Result<String, JsError> {
    let (sink, stream) = service_port_rs::web::page_end(port);
    let (transport, driver) = service_port_rs::client(sink, stream);
    wasm_bindgen_futures::spawn_local(driver);
    let docs = Client::<DocsProtocol>::new(Transport::remote(transport.clone()));
    let mut steps = Vec::new();

    // The node's facts are a query with no protocol behind them (see `big_node_core::info`), so the
    // page asks it as raw XRPC, which is what every client does for it.
    let response = transport
        .send(
            encode_request(
                <GetNodeInfo as Method>::XRPC,
                &RequestContext::root(),
                &HttpMetadata::default(),
                &GetNodeInfo {},
            )
            .map_err(failure)?,
        )
        .await
        .map_err(failure)?;
    let XrpcBody::Json(body) = response.body else {
        return Err(failure("node info answered with a byte body"));
    };
    if !response.status.is_success() {
        return Err(failure(format!(
            "node info answered {}: {}",
            response.status,
            String::from_utf8_lossy(&body)
        )));
    }
    let info: NodeInfo = serde_json::from_slice(&body).map_err(failure)?;
    steps.push(format!(
        "the page asked node info over the port: node {}",
        info.node_id
    ));

    let placement = format!("drawer {}", info.default_drawer.drawer);
    let mint = |scope: DocScope| {
        let docs = &docs;
        async move {
            docs.call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .map(|minted| minted.capability_id)
            .map_err(failure)
        }
    };
    let writer = mint(DocScope {
        create: BTreeSet::from([placement.clone()]),
        ..DocScope::default()
    })
    .await?;
    let key: DatumKey = format!("{NOTE}/main").parse().map_err(failure)?;
    let created = docs
        .call(
            RequestContext::root(),
            CreateDoc {
                capability: writer,
                command: CommandId::try_from("page-note".to_owned()).map_err(failure)?,
                placement,
                datums: BTreeMap::from([(
                    key.clone(),
                    serde_json::json!({"$type": NOTE, "value": "written by the page"}),
                )]),
            },
        )
        .await
        .map_err(failure)?;
    steps.push("the page created a document in the default drawer".to_owned());

    let reader = mint(DocScope {
        read: DocScope::read_all([created.doc_id.clone()]),
        ..DocScope::default()
    })
    .await?;
    let read = docs
        .call(
            RequestContext::root(),
            ReadDatums {
                capability: reader,
                doc_id: created.doc_id,
                at: At::Current,
                datums: Some(BTreeSet::from([key.clone()])),
                optimistic: false,
            },
        )
        .await
        .map_err(failure)?;
    let datum = serde_json::to_string(read.datums.get(&key).ok_or_else(|| failure("no datum"))?)
        .map_err(failure)?;
    if !datum.contains("written by the page") {
        return Err(failure(format!("the document read back as {datum}")));
    }
    steps.push("the page read the document back".to_owned());
    Ok(serde_json::to_string(&steps).expect("strings serialize"))
}
