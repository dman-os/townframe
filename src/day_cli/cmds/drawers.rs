use crate::interlude::*;
use crate::out::out;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::DescribeDrawer;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::Standing;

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

pub(super) async fn resolve(client: &crate::client::NodeClient, id: DrawerId) -> Res<DrawerRef> {
    list(client)
        .await?
        .into_iter()
        .map(|view| view.drawer)
        .find(|drawer| drawer.drawer == id)
        .ok_or_else(|| eyre::eyre!("this node holds no realm in {id}"))
}

async fn members(drawer: &str) -> Res<ExitCode> {
    let mut out = out();
    let id = drawer.parse().wrap_err("invalid drawer id")?;
    let client = lazy::node().await?;
    let drawer = resolve(&client, id).await?;
    // The descriptor is authority-adjacent metadata, not a signed datum: the drawer host opens the
    // drawer and answers what it read, and only a realm that still reads the drawer gets an answer.
    let descriptor = client
        .call(DescribeDrawer {
            capability: None,
            drawer,
        })
        .await
        .wrap_err("reading the drawer's descriptor failed")?;
    for entry in descriptor.roles {
        writeln!(out, "{:?}  {}", entry.role, DocId::new(entry.node.0))?;
    }
    Ok(ExitCode::SUCCESS)
}
