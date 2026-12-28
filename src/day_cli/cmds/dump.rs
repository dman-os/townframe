use std::collections::BTreeSet;
use std::io::Write;
use std::process::ExitCode;

use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::service::DescribeDrawer;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::reference::DatumKey;
use big_cartridges_core::protocol::ListCartridgeGrants;
use big_cartridges_core::protocol::ListCartridgeInstalls;
use big_nodule_core::protocol::ListNodules;
use serde_json::json;
use utils_rs::default;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use crate::client::NodeClient;
use crate::lazy;
use crate::out::out;

/// A raw debug view of what the node holds: pretty JSON on stdout, unpolished on purpose.
///
/// Every command reads through the node's existing methods as the operator, minting the
/// narrowest handle each read needs. What no method exposes is absent from the output, not
/// guessed at: `node` lists the drawers `listDrawers` returns and names each one to `drawer`.
#[derive(Debug, clap::Subcommand)]
pub enum DumpCommands {
    /// Everything: node info, installed cartridges and their grants, and every drawer the node
    /// holds a realm in with its documents and their datums
    Node,
    /// One drawer: its metadata, standing, documents and their datums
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
        DumpCommands::Drawer { drawer } => drawer_dump(&client, &parse_doc(&drawer)?).await?,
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

/// Everything the operator reaches: the node's own facts (`getNodeInfo`), its installed cartridges
/// and their grants, and every drawer it holds a realm in with that drawer's dump.
///
/// The drawers are what `listDrawers` returns through the operator's credential — there is no
/// node-local drawer list or known-drawers registry any more, one drawer is one Keyline realm. A
/// drawer that cannot be read is reported in its place, so one unsynced drawer does not hide the
/// rest.
async fn node(client: &NodeClient) -> Res<serde_json::Value> {
    let info = super::status::node_info(client).await?;
    let listed = client
        .call(ListDrawers { capability: None })
        .await
        .wrap_err("listing the drawers failed")?;
    let mut drawers = serde_json::Map::new();
    for view in listed.drawers {
        let id = DocId::new(view.drawer.drawer.node().0);
        let dump = match drawer_dump(client, &id).await {
            Ok(dump) => dump,
            Err(error) => json!({ "error": format!("{error:#}") }),
        };
        drawers.insert(id.to_string(), dump);
    }
    Ok(json!({
        "info": info,
        "carts": carts(client).await?,
        "grants": grants(client).await?,
        "drawers": drawers,
    }))
}

/// The drawer's metadata, view (its standing here and what it lists) and the datums of its
/// documents, read with one handle. A document that cannot be read is reported in its place.
async fn drawer_dump(client: &NodeClient, drawer: &DocId) -> Res<serde_json::Value> {
    let drawer_id =
        big_cabinet_core::drawer::node::DrawerId::new(big_cabinet_core::drawer::GroupKey(
            drawer.to_bytes32().wrap_err("a drawer id is 32 bytes")?,
        ));
    let capability = client
        .call(MintHostCapability {
            capability: None,
            scope: HostScope {
                drawer_steward: false,
                drawers: [(drawer_id, DrawerAccess::Read)].into(),
                create: false,
            },
            rights: Rights::USE,
            subject: None,
        })
        .await
        .wrap_err("minting a handle on the drawer failed")?
        .capability_id;
    let view = client
        .call(ListDrawers {
            capability: Some(capability),
        })
        .await
        .wrap_err("reading the drawer failed")?
        .drawers
        .into_iter()
        .find(|view| view.drawer.drawer == drawer_id)
        .ok_or_else(|| eyre::eyre!("this node holds no realm in {drawer}"))?;
    let metadata = client
        .call(DescribeDrawer {
            capability: Some(capability),
            drawer: view.drawer.clone(),
        })
        .await
        .wrap_err("reading the drawer's metadata failed")?;

    let ids: Vec<DocId> = view.docs.iter().map(|doc| doc.doc.clone()).collect();
    let mut datums = serde_json::Map::new();
    if !ids.is_empty() {
        let read_capability = mint_read(client, ids.iter().cloned()).await?;
        for id in ids {
            let read = match read_datums(client, read_capability, id.clone(), None).await {
                Ok(read) => read,
                Err(error) => json!({ "error": format!("{error:#}") }),
            };
            datums.insert(id.to_string(), read);
        }
    }
    Ok(json!({
        "drawerId": drawer,
        "metadata": metadata,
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
