use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use serde::Serialize;

use crate::guardrails::analysis::changed_symbols;
use crate::guardrails::policy::Policy;
use crate::guardrails::public_api;
use crate::guardrails::public_api::PublicApi;
use crate::guardrails::repository::Package;
use crate::guardrails::repository::Repository;
use crate::guardrails::repository::files;
use crate::guardrails::repository::relative;
use crate::interlude::*;

#[derive(Debug, Clone, Serialize)]
pub struct ApiImpactReport {
    pub package: String,
    pub snapshot_path: String,
    pub added_lines: Vec<String>,
    pub removed_lines: Vec<String>,
    pub external_crates: BTreeSet<String>,
    pub affected_consumers: BTreeSet<String>,
    pub required_checks: Vec<Vec<String>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OverlapReport {
    pub compared_worktrees: Vec<String>,
    pub symbol_overlaps: BTreeMap<String, Vec<String>>,
    pub migration_stream_overlaps: BTreeMap<String, Vec<String>>,
    pub api_contract_overlaps: BTreeMap<String, Vec<String>>,
}

fn api_packages(repo: &Repository) -> Vec<String> {
    let mut result = Vec::new();
    for name in repo.packages.keys() {
        if let Ok(path) = repo.policy_path(name)
            && path.is_file()
            && let Ok(text) = std::fs::read_to_string(&path)
            && let Ok(policy) = toml::from_str::<Policy>(&text)
            && policy.api.is_some()
        {
            result.push(name.clone());
        }
    }
    result.sort();
    result
}

pub fn api(
    root: &Path,
    package_name: Option<&str>,
    all: bool,
    accept: bool,
    json: bool,
) -> Res<bool> {
    let repo = Repository::load(root)?;
    let targets: Vec<String> = if all || package_name.is_none() {
        api_packages(&repo)
    } else if let Some(pkg) = package_name {
        vec![pkg.to_string()]
    } else {
        Vec::new()
    };
    eyre::ensure!(
        !targets.is_empty(),
        "no packages configured with [api] in guardrails.toml"
    );

    let mut all_ok = true;
    let mut reports = Vec::new();
    for name in &targets {
        let package = repo
            .packages
            .get(name)
            .ok_or_else(|| eyre::eyre!("unknown package `{name}`"))?;
        let policy_path = repo.policy_path(name)?;
        let policy: Policy = toml::from_str(
            &std::fs::read_to_string(&policy_path)
                .wrap_err_with(|| format!("reading {}", policy_path.display()))?,
        )?;
        let allowed = policy
            .api
            .ok_or_else(|| eyre::eyre!("package `{name}` has no [api] section in guardrails.toml"))?
            .external_crates;
        let api = read_public_api(&repo, package)?;
        eyre::ensure!(!api.is_empty(), "the public API of `{name}` is empty");
        let snapshot = api.render();
        if api.external_crates != allowed {
            all_ok = false;
            let exposed: Vec<_> = api.external_crates.difference(&allowed).collect();
            let stale: Vec<_> = allowed.difference(&api.external_crates).collect();
            eprintln!(
                "ERROR_EXTERNAL_API_TYPE [{name}]: `[api] external_crates` in guardrails.toml does not match the public API: newly exposed {exposed:?}, no longer exposed {stale:?}"
            );
        }

        let crate_dir = package
            .manifest_path
            .parent()
            .ok_or_eyre("manifest parent")?;
        let snapshot_path = crate_dir.join(public_api::FILE_NAME);
        let rel_snapshot = relative(root, &snapshot_path)?;

        if accept {
            std::fs::write(&snapshot_path, &snapshot)?;
            if !json {
                println!("api: wrote {rel_snapshot}");
            }
            continue;
        }

        // A package whose API was never blessed is compared against an empty file.
        let expected = if snapshot_path.is_file() {
            std::fs::read_to_string(&snapshot_path)?
        } else {
            String::new()
        };
        if expected == snapshot {
            if !json {
                println!("api: {rel_snapshot} ok");
            }
            continue;
        }
        all_ok = false;
        let before = public_api::declaration_lines(&expected);
        let after = public_api::declaration_lines(&snapshot);
        let consumers = repo.reverse_dependencies(name);
        reports.push(ApiImpactReport {
            package: name.clone(),
            snapshot_path: rel_snapshot,
            added_lines: after.difference(&before).cloned().collect(),
            removed_lines: before.difference(&after).cloned().collect(),
            external_crates: api.external_crates,
            required_checks: consumer_check_commands(&consumers),
            affected_consumers: consumers,
        });
    }

    print_api_reports(&reports, json)?;
    Ok(all_ok)
}

fn print_api_reports(reports: &[ApiImpactReport], json: bool) -> Res<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(reports)?);
        return Ok(());
    }
    for report in reports {
        eprintln!(
            "ERROR_PUBLIC_API [{}]: {} changed (+{} added, -{} removed)",
            report.package,
            report.snapshot_path,
            report.added_lines.len(),
            report.removed_lines.len()
        );
        for line in report.added_lines.iter().take(15) {
            eprintln!("  + {line}");
        }
        for line in report.removed_lines.iter().take(15) {
            eprintln!("  - {line}");
        }
        if !report.affected_consumers.is_empty() {
            eprintln!("  affected consumers: {:?}", report.affected_consumers);
        }
        eprintln!(
            "  to accept intentional contract change: `cargo x guardrails api --package {} --bless`",
            report.package
        );
    }
    Ok(())
}

fn consumer_check_commands(consumers: &BTreeSet<String>) -> Vec<Vec<String>> {
    let mut commands = Vec::new();
    for pkg in consumers {
        commands.push(vec![
            "cargo".into(),
            "clippy".into(),
            "--locked".into(),
            "-p".into(),
            pkg.clone(),
            "--all-targets".into(),
            "--all-features".into(),
        ]);
        commands.push(vec![
            "cargo".into(),
            "nextest".into(),
            "run".into(),
            "--locked".into(),
            "-p".into(),
            pkg.clone(),
        ]);
    }
    commands
}

fn read_public_api(repo: &Repository, package: &Package) -> Res<PublicApi> {
    let crate_dir = package
        .manifest_path
        .parent()
        .ok_or_eyre("manifest parent")?;
    let entry = ["lib.rs", "src/lib.rs", "main.rs"]
        .iter()
        .map(|name| crate_dir.join(name))
        .find(|path| path.is_file())
        .ok_or_else(|| eyre::eyre!("`{}` has no lib.rs or main.rs", package.name))?;
    let external_crates = package
        .dependencies
        .iter()
        .filter(|dependency| !repo.packages.contains_key(&dependency.name))
        .map(|dependency| {
            dependency
                .rename
                .as_ref()
                .unwrap_or(&dependency.name)
                .replace('-', "_")
        })
        .collect();
    PublicApi::read(&package.name, &entry, &external_crates)
}

pub fn overlap(
    root: &Path,
    base: Option<&Path>,
    worktrees_dir: Option<&Path>,
    json: bool,
) -> Res<bool> {
    // Every worktree is diffed against one trunk checkout. Comparing siblings
    // against each other would report a branch's own edits as overlap with
    // whichever sibling happened to sort first.
    let base = match base {
        Some(dir) => dir.canonicalize()?,
        None => match std::env::var_os("TOWNFRAME_TRUNK_DIR") {
            Some(dir) => PathBuf::from(dir).canonicalize()?,
            None => eyre::bail!(
                "overlap needs a trunk checkout to diff against: pass --base <dir> or set TOWNFRAME_TRUNK_DIR"
            ),
        },
    };
    eyre::ensure!(
        base.join("Cargo.toml").is_file(),
        "base {} is not a workspace checkout",
        base.display()
    );
    let parent = match worktrees_dir {
        Some(dir) => dir.to_path_buf(),
        None => root
            .parent()
            .ok_or_eyre("workspace root has no parent directory")?
            .to_path_buf(),
    };
    let mut worktrees = vec![root.to_path_buf()];
    if parent.is_dir() {
        for entry in std::fs::read_dir(&parent)? {
            let path = entry?.path();
            let canonical = path.canonicalize().unwrap_or_else(|_| path.clone());
            if path.is_dir()
                && path != root
                && canonical != base
                && path.join("Cargo.toml").is_file()
            {
                worktrees.push(path);
            }
        }
    }
    worktrees.sort();

    let mut symbol_touches: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut migration_touches: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut api_touches: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut compared_names = Vec::new();

    {
        for worktree in worktrees {
            let label = worktree
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_else(|| worktree.display().to_string());
            compared_names.push(label.clone());
            for file in files(&worktree.join("src"))? {
                let rel = relative(&worktree, &file)?;
                let base_file = base.join(&rel);
                if file.extension().is_some_and(|ext| ext == "rs") {
                    let cur_text = std::fs::read_to_string(&file).unwrap_or_default();
                    let base_text = std::fs::read_to_string(&base_file).unwrap_or_default();
                    if cur_text != base_text {
                        for sym in changed_symbols(&base_text, &cur_text) {
                            symbol_touches
                                .entry(format!("{rel}::{sym}"))
                                .or_default()
                                .push(label.clone());
                        }
                    }
                } else if file.extension().is_some_and(|ext| ext == "sql")
                    && file
                        .parent()
                        .and_then(Path::file_name)
                        .is_some_and(|dir_name| dir_name == "migrations")
                {
                    let cur_bytes = std::fs::read(&file).unwrap_or_default();
                    let base_bytes = std::fs::read(&base_file).unwrap_or_default();
                    if cur_bytes != base_bytes {
                        let stream = file
                            .parent()
                            .and_then(|parent_path| parent_path.strip_prefix(&worktree).ok())
                            .map(|rel_path| rel_path.display().to_string())
                            .unwrap_or(rel);
                        migration_touches
                            .entry(stream)
                            .or_default()
                            .push(label.clone());
                    }
                } else if file.file_name().and_then(|file_name| file_name.to_str())
                    == Some(public_api::FILE_NAME)
                {
                    let cur_text = std::fs::read_to_string(&file).unwrap_or_default();
                    let base_text = std::fs::read_to_string(&base_file).unwrap_or_default();
                    if cur_text != base_text {
                        api_touches.entry(rel).or_default().push(label.clone());
                    }
                }
            }
        }
    }

    symbol_touches.retain(|_, owners| {
        owners.sort();
        owners.dedup();
        owners.len() > 1
    });
    migration_touches.retain(|_, owners| {
        owners.sort();
        owners.dedup();
        owners.len() > 1
    });
    api_touches.retain(|_, owners| {
        owners.sort();
        owners.dedup();
        owners.len() > 1
    });

    let report = OverlapReport {
        compared_worktrees: compared_names,
        symbol_overlaps: symbol_touches,
        migration_stream_overlaps: migration_touches,
        api_contract_overlaps: api_touches,
    };

    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "overlap: compared {} worktree(s); {} symbol overlap(s), {} migration overlap(s), {} API contract overlap(s)",
            report.compared_worktrees.len(),
            report.symbol_overlaps.len(),
            report.migration_stream_overlaps.len(),
            report.api_contract_overlaps.len()
        );
        for (sym, trees) in &report.symbol_overlaps {
            println!("  SYMBOL {sym}: {:?}", trees);
        }
        for (stream, trees) in &report.migration_stream_overlaps {
            println!("  MIGRATION {stream}: {:?}", trees);
        }
        for (api, trees) in &report.api_contract_overlaps {
            println!("  API {api}: {:?}", trees);
        }
    }
    Ok(true)
}

/// Runs the `wire-surfaces` binary, which owns the generation (it needs the corpus crates, which
/// xtask must not depend on) and the evolution rules; xtask only invokes it, so `--bless` here
/// is `wire-surfaces bless` and the check is `wire-surfaces check`.
pub fn wire(root: &Path, bless: bool) -> Res<bool> {
    let status = std::process::Command::new("cargo")
        .current_dir(root)
        .args([
            "run",
            "--quiet",
            "-p",
            "wire_surfaces",
            "--bin",
            "wire-surfaces",
            "--",
        ])
        .arg(if bless { "bless" } else { "check" })
        .status()?;
    Ok(status.success())
}
