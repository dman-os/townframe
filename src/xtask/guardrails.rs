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

use serde::Serialize;

use crate::interlude::*;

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
mod tests {
    use super::*;
    use crate::guardrails::policy::Exemption;
    use crate::guardrails::policy::Policy;
    use crate::guardrails::policy::Reason;

    #[test]
    fn generated_files_are_exempt_from_authored_metrics() {
        let src = "// @generated by `cargo x sql gen`. Do not edit by hand.\npub fn a() {}\npub fn b() {}\n";
        let (metrics, findings) = analysis::scan("src/foo/sqlite/gen.rs", src);
        assert_eq!(metrics.len(), 1);
        assert!(metrics[0].generated);
        assert_eq!(metrics[0].definitions, 0);
        assert!(findings.is_empty());
    }

    #[test]
    fn detects_forbidden_patterns_and_missing_expect_reasons() {
        let src = r#"
            #[allow(dead_code)]
            #[expect(unused_variables)]
            pub use crate::inner::*;
            use tokio::sync::Mutex;

            pub fn bad(tx: std::sync::mpsc::Sender<u8>) {
                let _p = "/tmp/shared-test-dir";
                tx.send(1).ok();
            }

            #[test]
            #[ignore]
            fn skipped_test() {
                let _addr = "127.0.0.1:8080";
            }
        "#;
        let (_, findings) = analysis::scan("src/foo/lib.rs", src);
        let codes: std::collections::BTreeSet<&str> = findings
            .iter()
            .map(|finding| finding.code.as_str())
            .collect();
        assert!(codes.contains("ERROR_ALLOW_ATTRIBUTE"));
        assert!(codes.contains("ERROR_LINT_REASON"));
        assert!(codes.contains("ERROR_GLOB_EXPORT"));
        assert!(codes.contains("ERROR_SHARED_ASYNC_STATE"));
        assert!(codes.contains("ERROR_FIXED_TEMP_PATH"));
        assert!(codes.contains("ERROR_SEND_DISCARDED"));
        assert!(codes.contains("ERROR_IGNORED_TEST"));
        assert!(codes.contains("ERROR_FIXED_TEST_PORT"));
    }

    #[test]
    fn inline_sql_is_flagged_outside_queries_directories() {
        let src = r##"
            fn run() {
                let _a = "SELECT 1";
                let _b = r#"
                    INSERT INTO t VALUES (1)
                "#;
                let _c = "Select a file";
                let _d = "UPDATE";
            }
        "##;
        let (_, findings) = analysis::scan("src/foo/lib.rs", src);
        let sql: Vec<_> = findings
            .iter()
            .filter(|finding| finding.code == "ERROR_INLINE_SQL")
            .collect();
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0].actual, 2);
        let (_, queries) = analysis::scan("src/foo/queries/mod.rs", src);
        assert!(
            queries
                .iter()
                .all(|finding| finding.code != "ERROR_INLINE_SQL")
        );
    }

    #[test]
    fn runtime_sql_goes_through_the_builder_and_format_templates_are_flagged() {
        let src = r##"
            fn run(ids: &[Vec<u8>], table: &str) {
                let mut sql = Sql::new("SELECT id FROM t WHERE id IN ");
                sql.bind_list(ids.iter().cloned());
                sql.push(" AND x = 1").push("\n ORDER BY id");
                let mut insert = Sql::new("INSERT INTO t (a, b) VALUES ");
                insert.bind_tuples(ids.iter().map(|id| (id.clone(), 1_i64)));
                let _named = "SELECT 1 FROM t";
                let head = "DELETE FROM t WHERE id IN ";
                let _ = Sql::new(head);
                let _f = format!("SELECT * FROM {table}");
                let _g = format!("{table} is not sql");
                let mut out = String::new();
                write!(out, "UPDATE {table} SET a = 1").unwrap();
            }
        "##;
        let (_, findings) = analysis::scan("src/foo/lib.rs", src);
        let sql: Vec<_> = findings
            .iter()
            .filter(|finding| finding.code == "ERROR_INLINE_SQL")
            .collect();
        // the named literal, the bound-to-a-name head, the format! template and the write! template
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0].actual, 4);
    }

    #[test]
    fn driver_test_exemptions_cover_only_inline_sql_in_test_code() {
        let exemption = |code: &str, path: &str, symbol: &str| Exemption {
            code: code.into(),
            path: path.into(),
            symbol: symbol.into(),
            ceiling: 1,
            class: Reason::DriverTest,
            reason: "the SQL text is the subject".into(),
            reference: "docs/scratch/agent-guardrails-open-items.md".into(),
        };
        let policy_of = |exemption| Policy {
            version: 1,
            dependency_reason: "baseline".into(),
            allowed_dependencies: std::collections::BTreeSet::new(),
            allowed_dev_dependencies: std::collections::BTreeSet::new(),
            allowed_dependents: policy::Dependents::default(),
            api: policy::Api::default(),
            exemptions: vec![exemption],
            migrations: std::collections::BTreeMap::new(),
            builds: std::collections::BTreeMap::new(),
        };
        policy_of(exemption(
            "ERROR_INLINE_SQL",
            "src/foo/native/tests/shared.rs",
            "module::a_test",
        ))
        .validate()
        .unwrap();
        policy_of(exemption(
            "ERROR_INLINE_SQL",
            "src/foo/lib.rs",
            "module::tests::a_test",
        ))
        .validate()
        .unwrap();
        assert!(
            policy_of(exemption(
                "ERROR_INLINE_SQL",
                "src/foo/web.rs",
                "module::history"
            ))
            .validate()
            .is_err()
        );
        assert!(
            policy_of(exemption(
                "ERROR_MODULE_ITEMS",
                "src/foo/tests.rs",
                "module"
            ))
            .validate()
            .is_err()
        );
    }

    #[test]
    fn a_test_module_stays_inline_up_to_its_limit() {
        let module = |lines: usize| {
            let body = "    // a line\n".repeat(lines - 2);
            format!("#[cfg(test)]\nmod tests {{\n{body}}}\n")
        };
        let (_, fits) = analysis::scan("src/foo/bar.rs", &module(199));
        assert!(fits.is_empty());
        let (_, long) = analysis::scan("src/foo/bar.rs", &module(200));
        assert_eq!(long.len(), 1);
        assert_eq!(long[0].code, "ERROR_INLINE_TEST_MOD");
        assert_eq!((long[0].actual, long[0].limit), (201, 200));
    }

    #[test]
    fn test_code_is_known_by_its_path() {
        for path in [
            "src/foo/tests.rs",
            "src/foo/bar_tests.rs",
            "src/foo/bar/tests/topic.rs",
        ] {
            assert!(analysis::is_test_path(path), "{path}");
        }
        for path in ["src/foo/bar.rs", "src/foo/contests.rs"] {
            assert!(!analysis::is_test_path(path), "{path}");
        }
    }

    #[test]
    fn aggregates_methods_across_multiple_impl_blocks() {
        let mut src = String::from("pub struct GodObject;\n");
        for block in 0..5 {
            src.push_str("impl GodObject {\n");
            for method_idx in 0..9 {
                src.push_str(&format!("    pub fn m_{block}_{method_idx}(&self) {{}}\n"));
            }
            src.push_str("}\n");
        }
        let (metrics, findings) = analysis::scan("src/foo/lib.rs", &src);
        assert_eq!(metrics[0].methods.get("GodObject"), Some(&45));
        assert!(
            findings
                .iter()
                .any(|finding| finding.code == "ERROR_TYPE_ITEMS" && finding.actual == 45)
        );
    }

    #[test]
    fn policy_enforces_ceilings_and_detects_stale_exemptions() {
        let finding = Finding {
            code: "ERROR_MODULE_ITEMS".into(),
            path: "src/foo/lib.rs".into(),
            symbol: "module".into(),
            line: 1,
            actual: 45,
            limit: 40,
            message: "split responsibilities".into(),
        };
        let mut policy = Policy {
            version: 1,
            dependency_reason: "baseline".into(),
            allowed_dependencies: std::collections::BTreeSet::new(),
            allowed_dev_dependencies: std::collections::BTreeSet::new(),
            allowed_dependents: policy::Dependents::default(),
            api: policy::Api::default(),
            exemptions: vec![Exemption {
                code: "ERROR_MODULE_ITEMS".into(),
                path: "src/foo/lib.rs".into(),
                symbol: "module".into(),
                ceiling: 45,
                class: Reason::LegacyDebt,
                reason: "legacy module size".into(),
                reference: "agent-guardrails-open-items.md".into(),
            }],
            migrations: std::collections::BTreeMap::new(),
            builds: std::collections::BTreeMap::new(),
        };

        let active = policy
            .apply("src/foo/guardrails.toml", std::slice::from_ref(&finding))
            .unwrap();
        assert!(active.is_empty());

        let mut improved = finding.clone();
        improved.actual = 42;
        let stale = policy
            .apply("src/foo/guardrails.toml", std::slice::from_ref(&improved))
            .unwrap();
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0].code, "ERROR_STALE_EXEMPTION");

        let lowered = policy.ratchet(std::slice::from_ref(&improved));
        assert_eq!(lowered, 1);
        assert_eq!(policy.exemptions[0].ceiling, 42);
    }

    #[test]
    fn detects_changed_symbols_between_branches() {
        let base = "pub fn a() -> u32 { 1 }\npub fn b() -> u32 { 2 }\n";
        let branch = "pub fn a() -> u32 { 1 }\npub fn b() -> u32 { 99 }\n";
        let changed = analysis::changed_symbols(base, branch);
        assert!(changed.contains("module::fn b"));
        assert!(!changed.contains("module::fn a"));
    }
}
