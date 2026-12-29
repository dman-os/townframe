use std::io::Write;
use std::process::ExitCode;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::DescribeDrawer;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::Standing;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use crate::lazy;
use crate::out::out;

#[derive(Debug, clap::Subcommand)]
pub enum DrawersCommands {
    /// List the drawers this node holds a realm in
    ///
    /// One drawer per line: its id, how this node stands in it (`owner`, `member read`,
    /// `member edit`, `relay`, or `lapsed` once it lost standing), `default` for the node's
    /// default drawer or `this node's own` for the one with its own documents, and its title if it
    /// has one. A drawer whose admission has not arrived yet is not listed.
    Ls {
        /// Print JSON instead of text
        #[arg(long)]
        json: bool,
    },
    /// Show a drawer's metadata as JSON
    ///
    /// Includes accepted document kinds, default status, managed links and blob inventories.
    Describe {
        /// The drawer's id, as `day drawers ls` prints it
        drawer: String,
    },
}

pub async fn run(command: DrawersCommands) -> Res<ExitCode> {
    match command {
        DrawersCommands::Ls { json } => ls(json).await,
        DrawersCommands::Describe { drawer } => describe(&drawer).await,
    }
}

fn standing_text(standing: &Standing) -> String {
    match standing {
        Standing::Owner => "owner".to_owned(),
        Standing::Member { level } => format!("member {}", format!("{level:?}").to_lowercase()),
        Standing::Relay => "relay".to_owned(),
        Standing::Lapsed => "lapsed".to_owned(),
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
        let id = DocId::new(view.drawer.node().0);
        let default = match (view.realm_default, view.system) {
            (true, _) => "  default",
            (false, true) => "  this node's own",
            (false, false) => "",
        };
        // Anyone who owns a shared drawer writes its title, so it must not break the line or drive
        // the terminal.
        let title = view.title.map_or_else(String::new, |title| {
            format!("  {}", title.replace(char::is_control, " "))
        });
        writeln!(
            out,
            "{id}  {}{default}{title}",
            standing_text(&view.standing)
        )?;
    }
    Ok(ExitCode::SUCCESS)
}

/// Refuses a drawer this node holds no realm in, before anything is asked of it.
pub(super) async fn ensure_held(client: &crate::client::NodeClient, drawer: DrawerId) -> Res<()> {
    let held = list(client).await?.iter().any(|view| view.drawer == drawer);
    eyre::ensure!(held, "this node holds no realm in {drawer}");
    Ok(())
}

async fn describe(drawer: &str) -> Res<ExitCode> {
    let mut out = out();
    let drawer = drawer.parse().map_err(|_| {
        eyre::eyre!("`{drawer}` is not a drawer id; use an id from `day drawers ls`")
    })?;
    let client = lazy::node().await?;
    ensure_held(&client, drawer).await?;
    let metadata = client
        .call(DescribeDrawer {
            capability: None,
            drawer,
        })
        .await
        .wrap_err("reading the drawer's metadata failed")?;
    writeln!(out, "{}", serde_json::to_string_pretty(&metadata)?)?;
    Ok(ExitCode::SUCCESS)
}
