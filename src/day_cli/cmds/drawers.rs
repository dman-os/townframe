use crate::client::NodeClient;
use crate::interlude::*;
use crate::out::out;

use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::drawer::service::DismissDrawer;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use std::collections::BTreeSet;

/// The node's drawers are the acting individual's: the operator acts as the node's own individual,
/// so these commands show and change that individual's drawers.
#[derive(Debug, clap::Subcommand)]
pub enum DrawersCommands {
    /// List drawers: the node's default drawer, and any others named
    ///
    /// One drawer per line: its id, how the node's individual stands in it, `default` for the
    /// realm's default drawer, and how many documents it lists. A handle names the drawers it may
    /// see (the node has no all-drawers handle for the operator yet), so this shows the default
    /// drawer and the drawers given as arguments.
    Ls {
        /// Further drawers to show, by id
        drawers: Vec<String>,
        /// Print JSON instead of text
        #[arg(long)]
        json: bool,
    },
    /// Show one drawer: how the node stands in it and the documents it lists
    Get {
        /// The drawer's id
        drawer: String,
        /// Print JSON instead of text
        #[arg(long)]
        json: bool,
    },
    /// Print the default drawer's reference, creating it on first use
    ///
    /// The realm's default drawer is where loose documents go. The reference is `<drawer
    /// id>/<descriptor doc id>`: a name, not a capability.
    Default,
    /// Found a new drawer owned by the node's individual
    Create {
        /// The kinds of document it accepts (`owned`, `shared`, `reshared`, `included`); every
        /// kind when none is given
        #[arg(long = "accepts")]
        accepts: Vec<String>,
    },
    /// Stop showing a drawer the node's individual lost standing in
    ///
    /// Any other drawer is left alone.
    Dismiss {
        /// The drawer's id
        drawer: String,
    },
    /// Put a document into a drawer
    ///
    /// Without `--doc` a new document is created in the drawer (owned by it). With `--doc` an
    /// existing document is supplied into the drawer (shared: it stays rooted where it is). Only
    /// a curator's signature lists the document at once.
    AddDoc {
        /// The drawer's id
        drawer: String,
        /// An existing document to supply, by id
        #[arg(long)]
        doc: Option<String>,
    },
    /// Admit a principal to a drawer's members
    ///
    /// Needs the node's individual to administer the drawer's Members role.
    AddMember {
        /// The drawer's id
        drawer: String,
        /// The principal's key, in the text form of a drawer id
        principal: String,
        /// What the member may do in the drawer's content
        #[arg(long, value_enum)]
        level: LevelArg,
    },
    /// Remove a principal from a drawer's members
    RevokeMember {
        /// The drawer's id
        drawer: String,
        /// The principal's key, in the text form of a drawer id
        principal: String,
    },
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum LevelArg {
    Read,
    Edit,
}

impl From<LevelArg> for MemberLevel {
    fn from(level: LevelArg) -> Self {
        match level {
            LevelArg::Read => Self::Read,
            LevelArg::Edit => Self::Edit,
        }
    }
}

pub async fn run(command: DrawersCommands) -> Res<ExitCode> {
    let client = lazy::node().await?;
    let mut out = out();
    match command {
        DrawersCommands::Ls { drawers, json } => {
            let named = drawers
                .iter()
                .map(|drawer| parse_drawer(drawer))
                .collect::<Res<BTreeSet<_>>>()?;
            let default = default_drawer(&client).await?;
            let mut scope = named;
            scope.insert(default.drawer);
            let views = list(&client, scope).await?;
            if json {
                writeln!(out, "{}", serde_json::to_string_pretty(&views)?)?;
            } else {
                for view in &views {
                    writeln!(out, "{}", summary(view))?;
                }
            }
        }
        DrawersCommands::Get { drawer, json } => {
            let view = get(&client, parse_drawer(&drawer)?).await?;
            if json {
                writeln!(out, "{}", serde_json::to_string_pretty(&view)?)?;
            } else {
                writeln!(out, "{}", summary(&view))?;
                writeln!(out, "descriptor {}", view.drawer.descriptor)?;
                for doc in &view.docs {
                    writeln!(out, "{}  {:?}  {:?}", doc.doc, doc.kind, doc.state)?;
                }
            }
        }
        DrawersCommands::Default => {
            writeln!(out, "{}", reference_text(&default_drawer(&client).await?))?;
        }
        DrawersCommands::Create { accepts } => {
            let accepts = (!accepts.is_empty())
                .then(|| {
                    accepts
                        .iter()
                        .map(|kind| {
                            serde_json::from_value::<DocKind>(serde_json::Value::from(
                                kind.as_str(),
                            ))
                            .wrap_err_with(|| format!("`{kind}` is not a document kind"))
                        })
                        .collect::<Res<Vec<_>>>()
                })
                .transpose()?;
            let capability = mint(&client, BTreeSet::new(), true).await?;
            let created = client
                .call(CreateDrawer {
                    capability,
                    accepts,
                })
                .await
                .wrap_err("creating the drawer failed")?;
            writeln!(out, "{}", reference_text(&created))?;
        }
        DrawersCommands::Dismiss { drawer } => {
            let drawer_id = parse_drawer(&drawer)?;
            let capability = mint(&client, [drawer_id].into(), false).await?;
            client
                .call(DismissDrawer {
                    capability,
                    drawer: drawer_id,
                })
                .await
                .wrap_err("dismissing the drawer failed")?;
            writeln!(out, "dismissed {drawer}")?;
        }
        DrawersCommands::AddDoc { drawer, doc } => {
            let doc = doc
                .map(|doc| {
                    doc.parse::<DocId>()
                        .map_err(|error| eyre::eyre!("`{doc}` is not a document id: {error}"))
                })
                .transpose()?;
            let reference = get(&client, parse_drawer(&drawer)?).await?.drawer;
            let capability = mint(&client, [reference.drawer].into(), false).await?;
            let added = client
                .call(PutDoc {
                    capability,
                    request: AddDoc {
                        drawer: reference,
                        doc,
                    },
                })
                .await
                .wrap_err("adding the document failed")?;
            writeln!(
                out,
                "{}  {:?}  {}",
                added.doc,
                added.kind,
                if added.listed { "listed" } else { "not listed" }
            )?;
        }
        DrawersCommands::AddMember {
            drawer,
            principal,
            level,
        } => {
            let who = parse_principal(&principal)?;
            change_members(
                &client,
                &drawer,
                MemberChange::AddMember {
                    who,
                    level: level.into(),
                },
            )
            .await?;
            writeln!(out, "added {principal} to {drawer} at {level:?}")?;
        }
        DrawersCommands::RevokeMember { drawer, principal } => {
            let who = parse_principal(&principal)?;
            change_members(&client, &drawer, MemberChange::RemoveMember { who }).await?;
            writeln!(out, "revoked {principal} from {drawer}")?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Mints a handle for the one call that follows, narrowed to `drawers` (and to creating and
/// resolving the default drawer when `create`). A handle may only name the drawers its scope lists.
pub(super) async fn mint(
    client: &NodeClient,
    drawers: BTreeSet<DrawerId>,
    create: bool,
) -> Res<CapId> {
    Ok(client
        .call(MintHostCapability {
            capability: None,
            scope: HostScope { drawers, create },
            rights: Rights::USE,
            subject: None,
        })
        .await
        .wrap_err("minting a handle on the drawers failed")?
        .capability_id)
}

/// The node's default drawer, created on first use.
pub(super) async fn default_drawer(client: &NodeClient) -> Res<DrawerRef> {
    let capability = mint(client, BTreeSet::new(), true).await?;
    client
        .call(DefaultDrawer { capability })
        .await
        .wrap_err("resolving the default drawer failed")
}

/// The views of `drawers`, through one handle scoped to them.
pub(super) async fn list(
    client: &NodeClient,
    drawers: BTreeSet<DrawerId>,
) -> Res<Vec<DrawerView>> {
    let capability = mint(client, drawers, false).await?;
    Ok(client
        .call(ListDrawers { capability })
        .await
        .wrap_err("listing the drawers failed")?
        .drawers)
}

/// One drawer's view, which is also how a drawer id becomes the [`DrawerRef`] the changing
/// methods take.
pub(super) async fn get(client: &NodeClient, drawer: DrawerId) -> Res<DrawerView> {
    list(client, [drawer].into())
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| eyre::eyre!("the node's individual does not know the drawer {drawer}"))
}

async fn change_members(client: &NodeClient, drawer: &str, change: MemberChange) -> Res<()> {
    let reference = get(client, parse_drawer(drawer)?).await?.drawer;
    let capability = mint(client, [reference.drawer].into(), false).await?;
    client
        .call(ChangeMembers {
            capability,
            drawer: reference,
            change,
        })
        .await
        .wrap_err("the node refused the membership change")
}

pub(super) fn parse_drawer(drawer: &str) -> Res<DrawerId> {
    drawer
        .parse()
        .map_err(|error| eyre::eyre!("`{drawer}` is not a drawer id: {error}"))
}

fn parse_principal(principal: &str) -> Res<GroupKey> {
    principal
        .parse()
        .map_err(|error| eyre::eyre!("`{principal}` is not a principal key: {error}"))
}

fn reference_text(reference: &DrawerRef) -> String {
    format!("{}/{}", reference.drawer, reference.descriptor)
}

fn summary(view: &DrawerView) -> String {
    let standing = match view.standing {
        Standing::Owner => "owner".to_owned(),
        Standing::Member { level } => format!("member({level:?})").to_lowercase(),
        Standing::Lapsed { at } => format!("lapsed@{at}"),
    };
    let default = if view.realm_default { "  default" } else { "" };
    format!(
        "{}  {standing}{default}  {} docs",
        view.drawer.drawer,
        view.docs.len()
    )
}
