use crate::interlude::*;
use crate::out::out;

use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::reference::DatumKey;
use std::collections::BTreeSet;

#[derive(Debug, clap::Subcommand)]
pub enum DrawersCommands {
    /// List the drawers this node holds a realm in
    ///
    /// One drawer per line: its id, how this node stands in it (`owner`, `member read`,
    /// `member edit`, or `lapsed` once it lost standing), and `default` for the node's default
    /// drawer. A drawer whose admission has not arrived yet is not listed.
    Ls {
        /// Print JSON instead of text
        #[arg(long)]
        json: bool,
    },
    /// Show a drawer's roles
    ///
    /// One role per line, read from the drawer's descriptor: the role's name and the key of the
    /// keyhive group that plays it. Who is in a role is the graph's to say; a member is admitted by
    /// the group of their realm.
    Members {
        /// The drawer's id, as `day drawers ls` prints it
        drawer: String,
    },
}

pub async fn run(command: DrawersCommands) -> Res<ExitCode> {
    match command {
        DrawersCommands::Ls { json } => ls(json).await,
        DrawersCommands::Members { drawer } => members(&drawer).await,
    }
}

fn standing_text(standing: &Standing) -> String {
    match standing {
        Standing::Owner => "owner".to_owned(),
        Standing::Member { level } => format!("member {}", format!("{level:?}").to_lowercase()),
        Standing::Lapsed { .. } => "lapsed".to_owned(),
    }
}

/// The drawers the operator's node holds a realm in, with what each lists.
async fn list(client: &crate::client::NodeClient) -> Res<Vec<DrawerView>> {
    Ok(client
        .call(ListDrawers { capability: None })
        .await
        .wrap_err("listing the drawers failed")?
        .drawers)
}

async fn ls(as_json: bool) -> Res<ExitCode> {
    let mut out = out();
    let client = lazy::node().await?;
    let drawers = list(&client).await?;
    if as_json {
        writeln!(out, "{}", serde_json::to_string_pretty(&drawers)?)?;
        return Ok(ExitCode::SUCCESS);
    }
    for view in drawers {
        let id = DocId::new(view.drawer.drawer.node().0);
        let default = if view.realm_default { "  default" } else { "" };
        writeln!(out, "{id}  {}{default}", standing_text(&view.standing))?;
    }
    Ok(ExitCode::SUCCESS)
}

async fn members(drawer: &str) -> Res<ExitCode> {
    let mut out = out();
    let id: DocId = drawer
        .parse()
        .map_err(|error| eyre::eyre!("`{drawer}` is not a drawer id: {error}"))?;
    let client = lazy::node().await?;
    let view = list(&client)
        .await?
        .into_iter()
        .find(|view| DocId::new(view.drawer.drawer.node().0) == id)
        .ok_or_else(|| eyre::eyre!("this node holds no realm in {drawer}"))?;
    let descriptor_doc = view.drawer.descriptor.clone();
    let capability = super::dump::mint_read(&client, [descriptor_doc.clone()]).await?;
    let key = DatumKey::from_text(DrawerDescriptor::ID, "main")?;
    let read = super::dump::read_datums(
        &client,
        capability,
        descriptor_doc,
        Some(BTreeSet::from([key.clone()])),
    )
    .await?;
    let read: big_cabinet_core::doc::DatumsRead = serde_json::from_value(read)?;
    let Some(DatumRead::Accepted { value, .. }) = read.datums.get(&key) else {
        eyre::bail!("the drawer's descriptor is not readable here yet");
    };
    let descriptor: DrawerDescriptor = serde_json::from_value(value.clone())?;
    for entry in descriptor.roles {
        writeln!(out, "{:?}  {}", entry.role, DocId::new(entry.node.0))?;
    }
    Ok(ExitCode::SUCCESS)
}
