//! `day intxt`: make intxts on this node and find them again.
//!
//! The commands are hard-coded here until commands are generated from installed cartridges. They
//! drive [`intxt_nodule::Native`] as the node's operator, over whichever way the node is reached.
//!
//! An intxt is named by its root drawer's id, the id `day drawers ls` prints for it. Any prefix of
//! it that names one intxt on this node is accepted.

use std::io::Write;
use std::process::ExitCode;

use big_cabinet_core::DatumReference;
use big_cabinet_core::DocId;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::reference::ReferenceDocId;
use intxt_core::client::Index;
use intxt_core::generic::Title;
use intxt_nodule::Entry;
use intxt_nodule::Native;
use serde_json::json;
use utils_rs::default;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use crate::client::NodeXrpc;
use crate::lazy;
use crate::out::out;

mod associate;
mod associate_session;
mod capture;
mod follow;
pub(crate) mod record;

#[derive(Debug, clap::Subcommand)]
pub enum IntxtCommands {
    /// Install intxt's records on this node and enable them
    ///
    /// The node refuses to store a record whose schema no enabled cartridge brings. This publishes
    /// intxt's records as a cartridge under the node's own publisher, installs it and enables it.
    /// Running it again changes nothing.
    Install,
    /// Create an intxt
    ///
    /// Makes a drawer for the intxt and, in it, the index that holds its title, description and
    /// the order of its entries. Prints the new intxt's id.
    ///
    /// The command makes one attempt. If the node's answer is lost on the way, it says so and
    /// stops: running it again would make a second drawer, because the node cannot yet tell a
    /// repeat from a new request. `day intxt ls` shows whether the intxt was made.
    #[command(after_long_help = "Example:\n  day intxt new \"Datum refs move to dtxt\"")]
    New {
        /// The intxt's title
        title: String,
        /// The intxt's description, in Markdown
        #[arg(long)]
        description: Option<String>,
    },
    /// List the intxts this node holds
    ///
    /// One intxt per line: its id and its title. A drawer whose index is marked as an intxt's but
    /// cannot be read (a record is missing, or two documents claim to be the index) is listed with
    /// the reason in place of the title. Drawers that are not intxts are not listed.
    Ls {
        /// Print JSON instead of text
        #[arg(long)]
        json: bool,
    },
    /// Show an intxt's title, description and entries
    Show {
        /// The intxt's id, or a prefix of it that names one intxt
        intxt: String,
    },
    /// Associate a recorded Git range with an intxt
    ///
    /// Shares only the Git object IDs, the repository label and the optional result you give it.
    /// Fixed unless `--follow` is given. Readers need independent access to the Git objects.
    Associate(associate::Associate),
    /// Publish selected turns of a captured agent session into an intxt
    ///
    /// Reads one private session document, keeps only the named turns and explicitly selected
    /// tool outputs/diffs, remaps local identifiers and paths, and optionally publishes one
    /// commit range with its patch and metadata. The private capture is never shared.
    AssociateSession(Box<associate_session::AssociateSession>),
    /// Stop future updates to one association without withdrawing previously shared revisions
    Unfollow {
        /// The intxt's id, or a prefix that names one intxt
        intxt: String,
        /// The exact entry reference printed by `associate`
        entry: String,
    },
    /// Enable capture, list private activity, or record Git observations
    ///
    /// Nothing is written into a clone until `capture enable` is run for one of its worktrees.
    /// `recent` reads across recorded worktrees; the consent commands act on the current worktree.
    Capture {
        #[clap(subcommand)]
        command: capture::CaptureCommands,
        /// Say more on stderr
        #[arg(long, short)]
        verbose: bool,
    },
    /// Record an agent session, or pause and resume recording
    Record {
        #[clap(subcommand)]
        command: record::RecordCommands,
    },
}

pub async fn run(command: IntxtCommands) -> Res<ExitCode> {
    // Capture's consent commands and the ACP proxy reach the node themselves (or not at all):
    // `capture enable` is local and must not boot a node.
    match command {
        IntxtCommands::Capture { command, verbose } => command.run(verbose).await,
        IntxtCommands::Record { command } => command.run().await,
        other => produce(other).await,
    }
}

/// `day intxt install | new | ls | show`: the node's operator driving [`Native`].
async fn produce(command: IntxtCommands) -> Res<ExitCode> {
    let mut out = out();
    let client = lazy::node().await?;
    let native = Native::new(NodeXrpc(client));
    match command {
        IntxtCommands::Install => {
            let cartridge = native
                .install()
                .await
                .wrap_err("installing intxt's records failed")?;
            writeln!(
                out,
                "intxt's records are installed and enabled ({cartridge})"
            )?;
        }
        IntxtCommands::New { title, description } => {
            let command = CommandId::try_from(format!("day-intxt-new-{}", Uuid7::new()))
                .expect("a short ASCII label is a command id");
            let title = Title {
                title,
                description,
                extra: default(),
            };
            let (root, _index) = match native.create(title, command).await {
                Ok(created) => created,
                Err(intxt_nodule::Error::NotInstalled) => eyre::bail!(
                    "intxt's records are not installed on this node; run `day intxt install`"
                ),
                Err(error @ intxt_nodule::Error::AllocationUnknown(_)) => eyre::bail!(
                    "the node's answer was lost, so the intxt may or may not have been made; \
                     check `day intxt ls` and `day drawers ls` before running this again: {error}"
                ),
                Err(error) => return Err(error).wrap_err("creating the intxt failed"),
            };
            writeln!(out, "{}", id(root.drawer))?;
        }
        IntxtCommands::Ls { json: as_json } => {
            let intxts = native.list().await.wrap_err("listing the intxts failed")?;
            if as_json {
                let listed: Vec<_> = intxts
                    .iter()
                    .map(|(root, index)| match index {
                        Ok((doc, index)) => json!({
                            "id": id(root.drawer.drawer),
                            "index": doc,
                            "title": index.title.title,
                            "description": index.title.description,
                            "entries": index.body.order,
                        }),
                        Err(error) => json!({
                            "id": id(root.drawer.drawer),
                            "error": error.to_string(),
                        }),
                    })
                    .collect();
                writeln!(out, "{}", serde_json::to_string_pretty(&listed)?)?;
                return Ok(ExitCode::SUCCESS);
            }
            for (root, index) in intxts {
                let id = id(root.drawer.drawer);
                match index {
                    Ok((_, index)) => writeln!(out, "{id}  {}", index.title.title)?,
                    Err(error) => writeln!(out, "{id}  (unreadable: {error})")?,
                }
            }
        }
        IntxtCommands::Show { intxt } => {
            let (root, doc, index) = find(&native, &intxt).await?;
            writeln!(out, "{}", index.title.title)?;
            if let Some(description) = &index.title.description {
                writeln!(out, "\n{description}")?;
            }
            writeln!(out, "\nid     {}", id(root.drawer.drawer))?;
            writeln!(out, "index  {doc}")?;
            if index.body.order.is_empty() {
                writeln!(out, "no entries")?;
            }
            let entries = native
                .read_entries(root.drawer.drawer, &doc, &index.body)
                .await?;
            for (reference, entry) in index.body.order.iter().zip(entries) {
                match entry {
                    Entry::GitRange(range) => {
                        let repository = range
                            .repository
                            .as_deref()
                            .unwrap_or("(unnamed repository)");
                        let base = range.base.as_deref().unwrap_or("(root)");
                        let bytes = if range.pack.is_none() {
                            "Git objects external"
                        } else {
                            "pack referenced"
                        };
                        writeln!(
                            out,
                            "git    {}  {}..{}  ({bytes})  {reference}",
                            repository.escape_debug(),
                            base.escape_debug(),
                            range.tip.escape_debug()
                        )?;
                    }
                    Entry::GitResult(result) => writeln!(
                        out,
                        "result {}  (at {})  {reference}",
                        result.text.escape_debug(),
                        result.revision.location()
                    )?,
                    Entry::Session(session) => {
                        // The entry may name its session through `self`, which means nothing here.
                        let entry = reference.document().resolve(&doc);
                        let session = DatumReference::new(
                            ReferenceDocId::Concrete(session.session.document().resolve(&entry)),
                            session.session.key().clone(),
                        );
                        writeln!(out, "session {session}  {reference}")?
                    }
                    Entry::Unknown => {
                        writeln!(out, "entry  {}", serde_json::to_string(reference)?)?
                    }
                }
            }
        }
        IntxtCommands::Associate(args) => args.run(&native).await?,
        IntxtCommands::AssociateSession(args) => args.run(&native).await?,
        IntxtCommands::Unfollow { intxt, entry } => {
            follow::unfollow(&native, &intxt, &entry).await?
        }
        IntxtCommands::Capture { .. } | IntxtCommands::Record { .. } => {
            unreachable!("capture and record are dispatched before the node is reached")
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn find(native: &Native<NodeXrpc>, intxt: &str) -> Res<(DrawerView, DocId, Index)> {
    let intxts = native.list().await.wrap_err("listing the intxts failed")?;
    let mut matching = intxts
        .into_iter()
        .filter(|(root, _)| id(root.drawer.drawer).starts_with(intxt));
    let Some((root, index)) = matching.next() else {
        eyre::bail!("no intxt on this node has an id starting with `{intxt}`; see `day intxt ls`");
    };
    if matching.next().is_some() {
        eyre::bail!("`{intxt}` names more than one intxt; give more of the id");
    }
    let (doc, index) = index.wrap_err("the intxt's index cannot be read")?;
    Ok((root, doc, index))
}

/// A drawer's id as `day drawers ls` prints it: the drawer node's key in a document id's text
/// form. It is this command line's name for the drawer, not a reference to a document.
fn id(drawer: DrawerId) -> String {
    DocId::new(drawer.node().0).to_string()
}
