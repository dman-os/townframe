#![recursion_limit = "256"]

use crate::interlude::*;

use clap::builder::styling::AnsiColor;
use clap::*;

#[cfg(not(unix))]
compile_error!(
    "day_cli needs Unix domain sockets and file locks; there is no Windows transport yet"
);

mod interlude {
    pub use utils_rs::prelude::Arc;
    pub use utils_rs::prelude::Deserialize;
    pub use utils_rs::prelude::ERROR_MUTEX;
    pub use utils_rs::prelude::ERROR_TOKIO;
    pub use utils_rs::prelude::EyreOptExt;
    pub use utils_rs::prelude::Path;
    pub use utils_rs::prelude::PathBuf;
    pub use utils_rs::prelude::Res;
    pub use utils_rs::prelude::Serialize;
    pub use utils_rs::prelude::WrapErr;
    pub use utils_rs::prelude::debug;
    pub use utils_rs::prelude::default;
    pub use utils_rs::prelude::eyre;
    pub use utils_rs::prelude::json;
    pub use utils_rs::prelude::warn;

    pub use std::io::Write;
    pub use std::process::ExitCode;

    pub(crate) use crate::lazy;
}

mod client;
mod cmds;
mod config;
mod context;
mod lazy;
mod out;
#[cfg(test)]
mod tests;

shadow_rs::shadow!(build);

/// Report an escaped error ourselves instead of returning it from `main`. The standard library
/// prints a returned error as `Error: {err:?}`, and color-eyre's `Debug` begins every chain entry
/// with a newline (it expects its own header line above it), so the message would land on the
/// second line under a bare `Error:`. The alternate `Display` puts the message and its causes on
/// the first line.
fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(err) if out::is_stdout_closed(&err) => ExitCode::SUCCESS,
        Err(err) => {
            // A closed stderr leaves nowhere to report to, so the failed write is dropped and the
            // exit status carries the failure.
            writeln!(std::io::stderr(), "Error: {err:#}").ok();
            ExitCode::FAILURE
        }
    }
}

fn parse_args(args: impl IntoIterator<Item = std::ffi::OsString>) -> Result<Cli, clap::Error> {
    // Clap normally repeats the offending positional or option value. A user might
    // have pasted the link instead of redirecting stdin, even into a typed id slot.
    let mut invite = false;
    let mut sensitive = false;
    let parsed = Cli::try_parse_from(args.into_iter().inspect(|arg| {
        invite |= arg == "invite";
        if invite {
            sensitive |= arg.to_str().is_some_and(cmds::invite::sensitive_text);
        }
    }));
    let unsafe_to_print = match &parsed {
        Ok(cli) => sensitive && matches!(cli.command, StaticCommands::Invite { .. }),
        Err(error) => invite && error.use_stderr(),
    };
    if unsafe_to_print {
        return Err(clap::Error::raw(
            clap::error::ErrorKind::InvalidValue,
            "invalid invite arguments; see `day invite --help`. Supply links only via redirected stdin.\n",
        ));
    }
    parsed
}

fn run() -> Res<ExitCode> {
    // dotenv_flow::dotenv_flow().ok();
    let parsed = parse_args(std::env::args_os());
    // Tracing is the server's log: only the foreground server, which `node start --bg` runs and
    // whose stderr is its log file, narrates at `info`. Every other command prints its results
    // through `out` and shows only warnings on stderr; an explicit `RUST_LOG` overrides both.
    let serves = matches!(
        &parsed,
        Ok(Cli {
            command: StaticCommands::Node {
                command: cmds::node::NodeCommands::Start { bg: false }
            },
            ..
        })
    );
    utils_rs::tracing::setup_tracing_at(if serves { "info" } else { "warn" })?;

    // the static cli is for commands that
    // can be executed without having to
    // build up the dynamic sections of
    // the CLI into clap reprs
    let static_res = match try_static_cli(parsed) {
        Ok(StaticCliResult::Exit(code)) => {
            let shutdown_res = lazy::rt().block_on(lazy::shutdown());
            if code == ExitCode::SUCCESS {
                shutdown_res?;
            } else if let Err(err) = shutdown_res {
                warn!(?err, "shutdown failed after command failure");
            }
            return Ok(code);
        }
        Ok(val) => val,
        Err(err) => {
            let shutdown_res = lazy::rt().block_on(lazy::shutdown());
            if let Err(shutdown_err) = shutdown_res {
                warn!(?shutdown_err, "shutdown failed after command error");
            }
            return Err(err);
        }
    };

    let res = lazy::rt().block_on(async {
        tokio::select! {
            // FIXME: is this a good usage of ctrl_c?
            _ = tokio::signal::ctrl_c() => {
                Ok(ExitCode::FAILURE)
            }
            res = dynamic_cli(static_res) => res,
        }
    });
    let shutdown_res = lazy::rt().block_on(lazy::shutdown());
    match res {
        Ok(code) if code == ExitCode::SUCCESS => {
            shutdown_res?;
            Ok(code)
        }
        Ok(code) => {
            if let Err(err) = shutdown_res {
                warn!(?err, "shutdown failed after command failure");
            }
            Ok(code)
        }
        Err(err) => {
            if let Err(shutdown_err) = shutdown_res {
                warn!(?shutdown_err, "shutdown failed after command error");
            }
            Err(err)
        }
    }
}

fn try_static_cli(parsed: Result<Cli, clap::Error>) -> Res<StaticCliResult> {
    let cli = match parsed {
        Err(err) => {
            let kind = err.kind();
            use clap::error::ErrorKind;
            // these might be possible on the dynamic
            // cli so we don't abort immediately
            if kind == ErrorKind::InvalidSubcommand
                || kind == ErrorKind::InvalidValue
                || kind == ErrorKind::DisplayHelp
                || kind == ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
            {
                return Ok(StaticCliResult::ClapErr(err));
            }
            err.exit();
        }
        Ok(args) => args,
    };

    match cli.command {
        StaticCommands::Completions { shell } => {
            // don't handle completions now or the dynamic_cli
            // won't be included
            return Ok(StaticCliResult::Completions(shell));
        }
        _ => {
            // the rest of the commands can be statically handled
        }
    }

    lazy::set_node_flag(cli.node.clone());
    // The foreground server shuts its node down on SIGINT itself; racing it against Ctrl-C here
    // would drop the serving future with the node still booted.
    let owns_signals = matches!(
        cli.command,
        StaticCommands::Node {
            command: cmds::node::NodeCommands::Start { bg: false }
        }
    );
    lazy::rt()
        .block_on(async {
            if owns_signals {
                return static_cli(cli).await;
            }
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    Ok(ExitCode::FAILURE)
                }
                res = static_cli(cli) => res,
            }
        })
        .map(StaticCliResult::Exit)
}

async fn static_cli(cli: Cli) -> Res<ExitCode> {
    if let StaticCommands::Node {
        command: cmds::node::NodeCommands::Init { dir, relay, json },
    } = &cli.command
    {
        return cmds::init::run(dir.clone(), *relay, *json).await;
    }

    // Printed into a repository's instructions file, often before there is any node.
    if let StaticCommands::Intxt {
        command:
            cmds::intxt::IntxtCommands::Record {
                command: cmds::intxt::record::RecordCommands::Intents,
            },
    } = &cli.command
    {
        return cmds::intxt::record::intents();
    }

    #[cfg(feature = "docs")]
    if let StaticCommands::Docs { command } = cli.command {
        return cmds::docs::run(command);
    }

    let conf = lazy::config().await?;
    if !conf.node_dir.is_initialized() {
        eyre::bail!(
            "node not initialized at {}; run `day node init`",
            conf.cli_config.node_path.display()
        );
    }

    match cli.command {
        StaticCommands::Completions { .. } => unreachable!(),
        #[cfg(feature = "docs")]
        StaticCommands::Docs { .. } => unreachable!("handled before the node is looked up"),
        StaticCommands::Node { command } => cmds::node::run(command).await,
        StaticCommands::Carts { command } => cmds::carts::run(command).await,
        StaticCommands::Peers { command } => cmds::peers::run(command).await,
        StaticCommands::Drawers { command } => cmds::drawers::run(command).await,
        StaticCommands::Invite { command } => cmds::invite::run(command).await,
        StaticCommands::Grants { command } => cmds::grants::run(command).await,
        StaticCommands::Intxt { command } => cmds::intxt::run(command).await,
        StaticCommands::Dump { command } => cmds::dump::run(command).await,
        StaticCommands::Exec {
            nsid,
            input,
            get,
            body,
            range,
            output,
        } => cmds::exec::run(nsid, input, get, body, range, output).await,
    }
}

/// The part of the CLI that is built from the node rather than compiled in. Nothing is built from
/// the node yet, so this resolves what the static CLI deferred: help and unknown-subcommand
/// errors, and completions. Subcommands derived from the node's nodules would attach to
/// `root_cmd` here, after the node is known to be initialized, as daybook's `exec` did for plugs.
async fn dynamic_cli(static_res: StaticCliResult) -> Res<ExitCode> {
    let mut root_cmd = Cli::command();
    static_res.exit(Some(&mut root_cmd))
}

const CLAP_STYLE: clap::builder::Styles = clap::builder::Styles::styled()
    .header(AnsiColor::Yellow.on_default())
    .usage(AnsiColor::Green.on_default())
    .literal(AnsiColor::Green.on_default())
    .placeholder(AnsiColor::Green.on_default());

/// What a `day` command exits with. Every command follows it; the table is in `--help`.
const EXIT_CODES: &str = "\
Exit codes:
- 0: success
- 1: failure, the command could not do what was asked (the error is on stderr)
- 2: usage error, the arguments were not understood
- 3: no server running (`day node status`, which still reports what it found)

Output goes to stdout and diagnostics to stderr. Only `day node start` logs as it serves;
the other commands show warnings, and RUST_LOG overrides the level. Colour is used on a
terminal unless NO_COLOR is set.";

#[derive(Debug, clap::Parser)]
#[clap(
    name = "day",
    version,
    long_version = build::CLAP_LONG_VERSION,
    about,
    after_long_help = EXIT_CODES,
    styles = CLAP_STYLE
)]
struct Cli {
    /// The node's directory
    #[arg(long, global = true, env = "DAY_NODE", value_name = "DIR")]
    node: Option<PathBuf>,
    #[clap(subcommand)]
    command: StaticCommands,
}

#[derive(Debug, clap::Subcommand)]
enum StaticCommands {
    /// Set up, run, stop and inspect the node
    Node {
        #[clap(subcommand)]
        command: cmds::node::NodeCommands,
    },
    /// Installed cartridges
    #[clap(visible_alias = "cart")]
    Carts {
        #[clap(subcommand)]
        command: cmds::carts::CartsCommands,
    },
    /// Manage the peers the node's server dials at start
    #[clap(visible_alias = "peer")]
    Peers {
        #[clap(subcommand)]
        command: cmds::peers::PeersCommands,
    },
    /// The drawers this node holds a realm in
    #[clap(visible_alias = "drawer")]
    Drawers {
        #[clap(subcommand)]
        command: cmds::drawers::DrawersCommands,
    },
    /// Issue, preview and manage drawer invites and bids
    ///
    /// Use `day invite issue DRAWER --output private.link` and share the file privately.
    /// Preview with `day invite open < private.link` before submitting a bid. Never put
    /// a bearer link on the command line. Both nodes need a running `day node start`
    /// with a `peers` section in node.json for direct delivery. An empty object (`"peers": {}`)
    /// enables the endpoint without configuring bootstrap peers. There is no offline delivery.
    Invite {
        #[clap(subcommand)]
        command: cmds::invite::InviteCommands,
    },
    /// What cartridges may reach, and the requests they make for more
    #[clap(visible_alias = "grant")]
    Grants {
        #[clap(subcommand)]
        command: cmds::grants::GrantsCommands,
    },
    /// Make intxts on this node and find them again
    Intxt {
        #[clap(subcommand)]
        command: cmds::intxt::IntxtCommands,
    },
    /// Raw debug view of what the node holds, as JSON
    Dump {
        #[clap(subcommand)]
        command: cmds::dump::DumpCommands,
    },
    /// Execute an operation through the node's dispatch router and print the JSON answer
    #[clap(visible_alias = "x")]
    Exec {
        /// The operation's NSID, such as org.example.daybook.nodules.listNodules
        nsid: String,
        /// The operation's input as JSON (default: {})
        input: Option<String>,
        /// Call a query: send the input, an object of primitives, as the query string of a GET
        /// instead of the JSON body of a POST
        #[arg(long)]
        get: bool,
        /// Stream this file as the raw request body of an operation whose input is bytes, such
        /// as org.example.daybook.blobs.put; the input is then its parameters, as a query string
        #[arg(long, value_name = "FILE")]
        body: Option<std::path::PathBuf>,
        /// An HTTP Range, such as bytes=0-99, for an operation that answers part of its bytes
        #[arg(long, value_name = "RANGE")]
        range: Option<String>,
        /// Write an answer that is bytes, such as org.example.daybook.blobs.read, to this file
        #[arg(long, value_name = "FILE")]
        output: Option<std::path::PathBuf>,
    },
    /// Render the man pages and the Markdown reference (build tooling: `cargo x cli`)
    #[cfg(feature = "docs")]
    #[clap(hide = true)]
    Docs {
        #[clap(subcommand)]
        command: cmds::docs::DocsCommands,
    },
    /// Generate shell completions
    Completions {
        #[clap(value_enum)]
        shell: clap_complete::Shell,
    },
}

enum StaticCliResult {
    ClapErr(clap::Error),
    Exit(ExitCode),
    Completions(clap_complete::Shell),
}

impl StaticCliResult {
    /// Used for deferred exit after we've built the full cli
    fn exit(self, cmd: Option<&mut clap::Command>) -> Res<ExitCode> {
        use clap::CommandFactory;
        use clap_complete::aot::generate;
        match self {
            StaticCliResult::ClapErr(err) => err.exit(),
            StaticCliResult::Completions(shell) => {
                // `generate` panics when its writer fails, so it fills a buffer that `out` then
                // writes, where a closed stdout is an error like any other.
                let mut script = Vec::new();
                generate(
                    shell,
                    cmd.unwrap_or(&mut Cli::command()),
                    "day".to_string(),
                    &mut script,
                );
                out::out().write_all(&script)?;
                Ok(ExitCode::SUCCESS)
            }
            StaticCliResult::Exit(_) => unreachable!("can't happen"),
        }
    }
}
