//! Native intxt authoring.

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::AddedDoc;
use big_cabinet_core::drawer::views::EntryKind;
use big_cartridges_core::test_support::FixtureCartridge;
use intxt_core::generic::Body;
use intxt_core::generic::Intxt;
use intxt_core::generic::Title;
use service_client_core_rs::Client;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::Xrpc;
use service_core_rs::ClientError;
use service_core_rs::RequestContext;

/// Record-only for now: no callable create operation until both allocations can be replayed.
pub fn cartridge() -> FixtureCartridge {
    use big_cabinet_core::datum::Bundle;
    use big_cartridges_core::Cartridge;
    use intxt_core::UNIVERSE;

    let mut cartridge = FixtureCartridge::new(Cartridge::new(
        big_cartridges_core::example_cartridge!("intxt")
            .parse()
            .unwrap(),
        "0.1.0".parse().unwrap(),
    ));
    cartridge.authority = Some("org.example.intxt".into());
    cartridge.name = Some("intxt".into());
    cartridge.nodule = Some(big_cartridges_core::Nodule::default());
    let bundle = Bundle::new(&UNIVERSE, Vec::new());
    for lexicon in bundle.lexicons().unwrap() {
        cartridge.with_lexicon(serde_json::from_value(lexicon.file).unwrap());
    }
    // Only Body declares a storage form: order is a collaborative list.
    let document = bundle.document("Body").unwrap();
    cartridge.with_sidecar(Body::ID, serde_json::from_value(document.into()).unwrap());
    cartridge
}

#[derive(Debug, thiserror::Error)]
enum CreateError {
    #[error("drawer request: {0}")]
    Drawer(#[from] ClientError<DrawersError>),
    #[error("allocation outcome unknown; do not retry: {0}")]
    AllocationUnknown(#[source] ClientError<DrawersError>),
    #[error("index request: {0}")]
    Index(#[from] ClientError<DocsError>),
    #[error("new document is not owned and listed")]
    NotListed,
}

impl CreateError {
    fn allocation(error: ClientError<DrawersError>) -> Self {
        match error {
            ClientError::Transport {
                outcome_unknown: true,
                ..
            } => Self::AllocationUnknown(error),
            _ => Self::Drawer(error),
        }
    }
}

/// A single attempt as the native operator. Only the final write is command-keyed.
/// Never retry this sequence after an indeterminate response from either allocator.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "not exported until Cabinet can replay both allocations"
    )
)]
async fn create_once<H: HttpTransport>(
    transport: H,
    title: Title,
    command: CommandId,
) -> Result<(DrawerRef, DocId), CreateError> {
    let client = Client::new(Xrpc(transport));
    let drawer = client
        .call(
            RequestContext::root(),
            CreateDrawer {
                capability: None,
                accepts: None,
            },
        )
        .await
        .map_err(CreateError::allocation)?;
    let added = put(&client, &drawer, None).await?;
    if !added.listed || added.kind != EntryKind::Owned {
        return Err(CreateError::NotListed);
    }
    let set = [
        (Intxt::ID, serde_json::to_value(Intxt::default()).unwrap()),
        (Title::ID, serde_json::to_value(title).unwrap()),
        (Body::ID, serde_json::to_value(Body::default()).unwrap()),
    ]
    .map(|(tag, value)| (DatumKey::from_text(tag, "main").unwrap(), value));
    let kinds = DatumKinds::Only(set.iter().map(|(key, _)| key.tag().clone()).collect());
    let handle = client
        .call(
            RequestContext::root(),
            MintDocCapability {
                capability: None,
                rights: Rights::USE,
                subject: None,
                scope: DocScope {
                    write: [(added.doc.clone(), kinds)].into(),
                    ..DocScope::default()
                },
            },
        )
        .await?;
    client
        .call(
            RequestContext::root(),
            WriteDatums {
                capability: handle.capability_id,
                command: Some(command),
                drawer: drawer.drawer,
                doc_id: added.doc.clone(),
                mode: WriteMode::AtCurrent,
                set: set.into(),
                remove: Default::default(),
            },
        )
        .await?;
    Ok((drawer, added.doc))
}

async fn put<H: HttpTransport>(
    client: &Client<Xrpc<H>>,
    drawer: &DrawerRef,
    doc: Option<DocId>,
) -> Result<AddedDoc, CreateError> {
    let handle = client
        .call(
            RequestContext::root(),
            MintHostCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: HostScope {
                    drawers: [(drawer.drawer, DrawerAccess::Write)].into(),
                    ..HostScope::default()
                },
            },
        )
        .await?;
    client
        .call(
            RequestContext::root(),
            PutDoc {
                capability: handle.capability_id,
                request: AddDoc {
                    drawer: drawer.clone(),
                    doc,
                },
            },
        )
        .await
        .map_err(CreateError::allocation)
}

#[cfg(test)]
mod e2e;
