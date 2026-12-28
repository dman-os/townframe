use std::path::Path;
use std::path::PathBuf;

use serde::Serialize;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

pub mod analysis;
pub mod contracts;
pub mod debt;
mod declared;
pub mod docs;
pub mod layout;
pub mod manifests;
pub mod matrix;
pub mod policy;
pub mod public_api;
pub mod records;
pub mod repository;
pub mod validation;
pub mod wire;
mod wire_text;

#[derive(Debug, clap::Subcommand)]
pub enum GuardrailsCmd {
    /// Run all AST, architecture, migration-identity, and documentation guardrails.
    Lint {
        #[arg(long)]
        package: Option<String>,
        /// Lint only the packages these files belong to.
        #[arg(conflicts_with = "package")]
        files: Vec<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Compile every crate against its declared `[builds.<target>]` contracts.
    CheckMatrix {
        #[arg(long)]
        package: Option<String>,
        #[arg(long)]
        target: Option<String>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Emit full workspace symbol/module/dependency/migration inventory as JSON.
    Inventory {
        #[arg(long)]
        package: Option<String>,
    },
    /// Bootstrap crate-local `guardrails.toml` policies once with reasoned legacy exemptions.
    Adopt {
        #[arg(long, required = true)]
        reason: String,
        #[arg(long, required = true)]
        reference: String,
    },
    /// Ratchet down existing exemption ceilings that have improved; never adds or raises ceilings.
    Bless {
        #[arg(long)]
        package: Option<String>,
    },
    /// Fail when the branch added `LEGACY_DEBT`: per rule, the ceilings may move or fall, not rise.
    Debt {
        /// The trunk; the branch is compared with the commit it left it at.
        #[arg(long, default_value = "origin/main")]
        base: String,
    },
    /// Compute affected crates and validation commands for workspace-relative changed paths.
    Plan {
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    /// Check or bless each crate's `public.md` and print change-impact reports.
    Api {
        #[arg(long)]
        package: Option<String>,
        /// Check only the packages these files belong to.
        #[arg(conflicts_with_all = ["package", "all"])]
        files: Vec<PathBuf>,
        #[arg(long)]
        all: bool,
        #[arg(long, alias = "accept")]
        bless: bool,
        #[arg(long)]
        check: bool,
        #[arg(long)]
        json: bool,
    },
    /// Judge how each crate's `lexicons/` and `sidecars/` changed since the branch left `base`.
    Wire {
        #[arg(long, default_value = "origin/main")]
        base: String,
        /// First write the files from the types, then each owner's `public.md`.
        #[arg(long)]
        bless: bool,
        /// Write one crate's files instead of every owner's.
        #[arg(long, requires = "bless")]
        package: Option<String>,
    },
    /// List the decision records (ADRs and FDRs), with what amends each.
    Records {
        /// Only the records with this status, e.g. `proposed`.
        #[arg(long)]
        status: Option<String>,
        /// List the records on other branches that this branch never had.
        #[arg(long, conflicts_with = "status")]
        stranded: bool,
    },
    /// Record a source-bound validation receipt around a command execution.
    Record {
        #[arg(long)]
        output: PathBuf,
        #[arg(required = true, last = true)]
        command: Vec<String>,
    },
    /// Verify that a validation receipt matches the current source tree and toolchain.
    Verify { receipt: PathBuf },
    /// Check effective rustflags, sysroot identity, rustfmt/profile config, and build environment.
    Doctor {
        #[arg(long)]
        json: bool,
    },
    /// Detect symbol-level, migration-stream, and API-contract overlap across sibling worktrees.
    Overlap {
        /// Trunk checkout every worktree is diffed against (default: $TOWNFRAME_TRUNK_DIR).
        #[arg(long)]
        base: Option<PathBuf>,
        #[arg(long)]
        worktrees_dir: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Finding {
    pub code: String,
    pub path: String,
    pub symbol: String,
    pub line: usize,
    pub actual: usize,
    pub limit: usize,
    pub message: String,
}

impl Finding {
    pub fn new(
        code: &str,
        path: &str,
        symbol: &str,
        line: usize,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            path: path.into(),
            symbol: symbol.into(),
            line,
            actual: 1,
            limit: 0,
            message: message.into(),
        }
    }
}

pub fn dispatch(root: &Path, cmd: GuardrailsCmd) -> Res<()> {
    let root = root.canonicalize()?;
    let ok = match cmd {
        GuardrailsCmd::Lint {
            package,
            files,
            json,
        } => run_check(&root, package, &files, json)?,
        GuardrailsCmd::CheckMatrix {
            package,
            target,
            dry_run,
        } => {
            let repo = repository::Repository::load(&root)?;
            matrix::run(&repo, package.as_deref(), target.as_deref(), dry_run)?;
            true
        }
        GuardrailsCmd::Inventory { package } => {
            let repo = repository::Repository::load(&root)?;
            let report = repo.scan(package.map(|name| [name].into()).as_ref())?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            true
        }
        GuardrailsCmd::Adopt { reason, reference } => {
            let repo = repository::Repository::load(&root)?;
            let report = repo.scan(None)?;
            repo.adopt(&report, &reason, &reference)?;
            println!(
                "adopted guardrails policies for {} targets",
                report.findings.len()
            );
            true
        }
        GuardrailsCmd::Bless { package } => {
            let repo = repository::Repository::load(&root)?;
            let report = repo.scan(package.map(|name| [name].into()).as_ref())?;
            let lowered = repo.bless(&report)?;
            println!("ratcheted down {lowered} exemption(s)");
            true
        }
        GuardrailsCmd::Debt { base } => debt::check(&root, &base)?,
        GuardrailsCmd::Plan { files } => {
            let repo = repository::Repository::load(&root)?;
            println!("{}", serde_json::to_string_pretty(&repo.plan(&files)?)?);
            true
        }
        GuardrailsCmd::Api {
            package,
            files,
            all: _,
            bless,
            check: _,
            json,
        } => contracts::api(&root, package, &files, bless, json)?,
        GuardrailsCmd::Wire {
            base,
            bless,
            package,
        } => {
            if bless {
                wire::bless(&root, package.as_deref())?;
            }
            wire::check(&root, &base)?
        }
        GuardrailsCmd::Records { status, stranded } => {
            if stranded {
                records::stranded(&root)?;
            } else {
                records::list(&root, status.as_deref())?;
            }
            true
        }
        GuardrailsCmd::Record { output, command } => validation::record(&root, &output, &command)?,
        GuardrailsCmd::Verify { receipt } => validation::verify(&root, &receipt)?,
        GuardrailsCmd::Doctor { json } => validation::doctor(&root, json)?,
        GuardrailsCmd::Overlap {
            base,
            worktrees_dir,
            json,
        } => contracts::overlap(&root, base.as_deref(), worktrees_dir.as_deref(), json)?,
    };
    eyre::ensure!(ok, "guardrails check failed");
    Ok(())
}

fn run_check(root: &Path, package: Option<String>, files: &[PathBuf], json: bool) -> Res<bool> {
    let repo = repository::Repository::load(root)?;
    let only = match package {
        Some(name) => Some([name].into()),
        None if files.is_empty() => None,
        None => Some(repo.owners(files)?),
    };
    let report = repo.scan(only.as_ref())?;
    let mut findings = repo.check(&report)?;
    findings.extend(repo.check_dependents()?);
    findings.extend(matrix::validate(&repo)?);
    findings.extend(manifests::scan_root(&repo)?);
    if json {
        println!("{}", serde_json::to_string_pretty(&findings)?);
    } else {
        for finding in &findings {
            println!(
                "{}:{}: {} [{}]: {} ({} > {})",
                finding.path,
                finding.line,
                finding.code,
                finding.symbol,
                finding.message,
                finding.actual,
                finding.limit
            );
        }
        println!(
            "{} diagnostics; {} source modules inventoried",
            findings.len(),
            report.metrics.len()
        );
    }
    Ok(findings.is_empty())
}

#[cfg(test)]
#[path = "guardrails_tests.rs"]
mod tests;
