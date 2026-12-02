use super::drawers;
use crate::client::NodeClient;
use crate::interlude::*;
use crate::out::out;

use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::reference::DatumKey;
use big_cartridges_core::protocol::ListCartridgeGrants;
use big_cartridges_core::protocol::ListCartridgeInstalls;
use big_nodule_core::protocol::ListNodules;
use std::collections::BTreeSet;

/// A raw debug view of what the node holds: pretty JSON on stdout, unpolished on purpose.
///
/// Every command reads through the node's existing methods as the operator, minting the
/// narrowest handle each read needs. What no method exposes is absent from the output, not
/// guessed at: the operator has no all-drawers handle, so `node` reaches the default drawer
/// `getNodeInfo` names, and any other drawer is named to `drawer`.
#[derive(Debug, clap::Subcommand)]
pub enum DumpCommands {
    /// Everything: node info, the node's default drawer with its documents and their datums, and
    /// the installed cartridges with their grants
    Node,
    /// One drawer: its view (standing, listed documents) and the datums of those and its descriptor
    Drawer {
        /// The drawer's id
        drawer: String,
    },
    /// One document's datums, or one datum by key
    Doc {
        /// The document's id
        doc: String,
        /// A datum key, such as `note/main`
        key: Option<String>,
    },
    /// What cartridges may do: every grant of every cartridge
    Grants,
    /// Installed cartridges and their nodules
    Carts,
}

pub async fn run(command: DumpCommands) -> Res<ExitCode> {
    let client = lazy::node().await?;
    let dumped = match command {
        DumpCommands::Node => node(&client).await?,
        DumpCommands::Drawer { drawer } => drawer_dump(&client, drawers::parse_drawer(&drawer)?).await?,
        DumpCommands::Doc { doc, key } => {
            let key = key
                .map(|key| {
                    key.parse::<DatumKey>()
                        .map_err(|error| eyre::eyre!("`{key}` is not a datum key: {error}"))
                })
                .transpose()?;
            let doc = parse_doc(&doc)?;
            let capability = mint_read(&client, [doc.clone()]).await?;
            read_datums(
                &client,
                capability,
                doc,
                key.map(|key| BTreeSet::from([key])),
            )
            .await?
        }
        DumpCommands::Grants => grants(&client).await?,
        DumpCommands::Carts => carts(&client).await?,
    };
    writeln!(out(), "{}", serde_json::to_string_pretty(&dumped)?)?;
    Ok(ExitCode::SUCCESS)
}

fn parse_doc(doc: &str) -> Res<DocId> {
    doc.parse()
        .map_err(|error| eyre::eyre!("`{doc}` is not a document or drawer id: {error}"))
}

/// Everything the operator reaches: the node's info and its default drawer (the drawer the info
/// names), then the grants and installs. A document that cannot be read is reported in its place,
/// so one unsynced document does not hide the rest.
async fn node(client: &NodeClient) -> Res<serde_json::Value> {
    let info = super::status::node_info(client).await?;
    let default_drawer = drawer_dump(client, info.default_drawer.drawer).await?;
    Ok(json!({
        "info": info,
        "defaultDrawer": default_drawer,
        "grants": grants(client).await?,
        "carts": carts(client).await?,
    }))
}

/// The drawer's view, and the datums of its listed documents and of its descriptor, read with one
/// handle. A document that cannot be read is reported in its place.
async fn drawer_dump(client: &NodeClient, drawer: DrawerId) -> Res<serde_json::Value> {
    let view: DrawerView = drawers::get(client, drawer).await?;
    let ids: Vec<DocId> = view
        .docs
        .iter()
        .map(|listed| listed.doc.clone())
        .chain([view.drawer.descriptor.clone()])
        .collect();
    let read_capability = mint_read(client, ids.iter().cloned()).await?;
    let mut datums = serde_json::Map::new();
    for id in ids {
        let read = match read_datums(client, read_capability, id.clone(), None).await {
            Ok(read) => read,
            Err(error) => json!({ "error": format!("{error:#}") }),
        };
        datums.insert(id.to_string(), read);
    }
    Ok(json!({
        "drawerId": drawer,
        "view": view,
        "datums": datums,
    }))
}

/// A handle that reads every datum kind of `docs`, which is as much as a dump asks for.
async fn mint_read(client: &NodeClient, docs: impl IntoIterator<Item = DocId>) -> Res<CapId> {
    Ok(client
        .call(MintDocCapability {
 capability: None,
            scope: DocScope {
                read: DocScope::read_all(docs),
                ..default()
            },
            rights: Rights::USE,
            subject: None,
        })
        .await
        .wrap_err("minting a read handle failed")?
        .capability_id)
}

async fn read_datums(
    client: &NodeClient,
    capability: CapId,
    doc_id: DocId,
    datums: Option<BTreeSet<DatumKey>>,
) -> Res<serde_json::Value> {
    let read = client
        .call(ReadDatums {
            capability,
            doc_id,
            at: At::Current,
            datums,
            optimistic: false,
        })
        .await
        .wrap_err("reading the document's datums failed")?;
    Ok(serde_json::to_value(read)?)
}

async fn grants(client: &NodeClient) -> Res<serde_json::Value> {
    let grants = client
        .call(ListCartridgeGrants { cartridge_id: None })
        .await
        .wrap_err("listing the grants failed")?;
    Ok(serde_json::to_value(grants)?)
}

async fn carts(client: &NodeClient) -> Res<serde_json::Value> {
    let installs = client
        .call(ListCartridgeInstalls {})
        .await
        .wrap_err("listing the installs failed")?;
    let nodules = client
        .call(ListNodules {})
        .await
        .wrap_err("listing the nodules failed")?;
    Ok(json!({ "installs": installs, "nodules": nodules }))
}
