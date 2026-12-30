//! Judges how the checked-in wire contracts changed since the branch left the trunk.
//!
//! A crate's own test keeps its files in its `schemas/` directory equal to its types. What that test
//! cannot tell is whether the new shape may keep the old NSID, so the files are compared with the
//! commit the branch left the trunk at, by NSID: a contract may move to another crate.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use lexicon_contract::Contract;
use lexicon_contract::evolution;
use lexicon_contract::items;
use lexicon_contract::nsid_of;
use lexicon_contract::stability::Declared;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use crate::guardrails::contracts;
use crate::guardrails::records::git;
use crate::guardrails::repository::Repository;

/// The unit test of each owner that compares its types with its files.
const CONTRACT_TEST: &str = "test(/^contract::the_checked_in_contract_is_current$/)";

/// Contracts by NSID. An NSID has one owner, so it is an error for two crates to hold one.
type Contracts = BTreeMap<String, Contract>;

/// Where contracts are at the base commit. This branch has them only in `src/<crate>/schemas/`,
/// but a base from before they moved there has them under `<root>/schemas/<crate>/`, or in
/// `src/<crate>/` before that, or in `src/wire_surfaces/snapshot/` before that. Without `src` such
/// a base has no contracts, every one of today's counts as new, and a breaking change to a stable
/// one passes. Only `schemas` can go once all open branches have the move in their base.
const AT_BASE: [&str; 2] = ["schemas", "src"];

pub fn check(root: &Path, trunk: &str) -> Res<bool> {
    let base = git(root, &["merge-base", "HEAD", trunk])
        .wrap_err_with(|| format!("finding where this branch left `{trunk}`"))?;
    let base = base.trim();
    let after = checked_in(root)?;
    let before = changed_since(root, base)?;
    let verdict = judge(&before, &after);
    for line in &verdict.stabilized {
        println!("STABILIZED {line}");
    }
    for line in &verdict.violations {
        println!("ERROR_WIRE_EVOLUTION {line}");
    }
    println!("wire: {} contracts, {} touched", after.len(), before.len());
    Ok(verdict.violations.is_empty())
}

/// Writes the contracts of `package`, or of every owner, from its types, then each one's
/// `public.md`. Only compiled code knows what `serde` and `schemars` make of a type, so the
/// owners' tests do the writing.
pub fn bless(root: &Path, package: Option<&str>) -> Res<()> {
    let repo = Repository::load(root)?;
    let owners: Vec<&str> = repo
        .packages
        .values()
        .filter(|owner| {
            package.is_none_or(|name| owner.name == name)
                // Not only a dev-dependency: a crate can build contracts outside its tests too.
                && owner
                    .dependencies
                    .iter()
                    .any(|dependency| dependency.name == "lexicon_contract")
                && owner.manifest_path.with_file_name("contract.rs").is_file()
        })
        .map(|owner| owner.name.as_str())
        .collect();
    eyre::ensure!(!owners.is_empty(), "no package has a contract test to run");
    let status = Command::new("cargo")
        .current_dir(root)
        .env("BLESS_CONTRACT", "1")
        .args(["nextest", "run", "--lib", "-E", CONTRACT_TEST])
        .args(owners.iter().flat_map(|owner| ["-p", owner]))
        .status()?;
    eyre::ensure!(status.success(), "the contract tests failed: {status}");
    for owner in owners {
        contracts::api(root, Some(owner.to_owned()), &[], true, false)?;
    }
    Ok(())
}

fn insert(contracts: &mut Contracts, found: Vec<Contract>) -> Res<()> {
    for contract in found {
        let nsid = contract.nsid().to_owned();
        eyre::ensure!(
            contracts.insert(nsid.clone(), contract).is_none(),
            "two crates check in a contract for `{nsid}`"
        );
    }
    Ok(())
}

fn checked_in(root: &Path) -> Res<Contracts> {
    let mut contracts = Contracts::new();
    for entry in std::fs::read_dir(root.join("src"))? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let crate_dir = entry.path();
        if !crate_dir.join("schemas").is_dir() {
            continue;
        }
        // Deleting a crate leaves its contracts behind, where they would pass for published ones.
        eyre::ensure!(
            crate_dir.join("Cargo.toml").is_file(),
            "{} holds contracts, but there is no crate at {}",
            crate_dir.join("schemas").display(),
            crate_dir.display()
        );
        let found = Contract::read(&crate_dir)
            .wrap_err_with(|| format!("reading the contracts of {}", crate_dir.display()))?;
        insert(&mut contracts, found)?;
    }
    Ok(contracts)
}

/// The contracts as they were at `base`, of every NSID whose files the branch touched.
fn changed_since(root: &Path, base: &str) -> Res<Contracts> {
    let touched: BTreeSet<String> = git(
        root,
        &[
            &["diff", "--name-only", "--no-renames", base, "--"],
            &AT_BASE[..],
        ]
        .concat(),
    )?
    .lines()
    .filter_map(|path| Some(nsid_of(contract_relative(path)?)?.to_owned()))
    .collect();
    if touched.is_empty() {
        return Ok(Contracts::new());
    }
    let mut files = BTreeMap::new();
    let at_base = git(
        root,
        &[&["ls-tree", "-r", "--name-only", base, "--"], &AT_BASE[..]].concat(),
    )?;
    for path in at_base.lines() {
        if let Some(relative) = contract_relative(path)
            && nsid_of(relative).is_some_and(|nsid| touched.contains(nsid))
        {
            let text = git(root, &["show", &format!("{base}:{path}")])?;
            files.insert(relative.to_owned(), text);
        }
    }
    let mut before = Contracts::new();
    insert(&mut before, Contract::from_files(&files)?)?;
    Ok(before)
}

/// The part of a contract file's path that is below its owner's directory, in any layout of
/// [`AT_BASE`].
fn contract_relative(path: &str) -> Option<&str> {
    let start = path
        .rfind("/lexicons/")
        .or_else(|| path.rfind("/sidecars/"))?;
    Some(&path[start + 1..])
}

#[derive(Default)]
struct Verdict {
    violations: Vec<String>,
    /// One line for each item that is stable now and was not. Stabilizing is the operator's
    /// decision, so each one is named for the reviewer.
    stabilized: Vec<String>,
}

/// `before` holds the contracts the branch touched, `after` all there are now.
fn judge(before: &Contracts, after: &Contracts) -> Verdict {
    let mut verdict = Verdict::default();
    for (nsid, old) in before {
        match after.get(nsid) {
            Some(new) => {
                verdict.violations.extend(evolution::violations(
                    nsid,
                    old.surface(),
                    new.surface(),
                ));
            }
            // An unstable contract may be dropped. A stable one has data in drawers, and other
            // cartridges may name it.
            None if items::items(&old.surface())[""].is_stable() => {
                verdict.violations.push(format!(
                    "{nsid}: breaking change: the stable Lexicon is no longer published; there is \
                     no retirement path, deprecate it and keep shipping it"
                ));
            }
            None => {}
        }
    }
    for (nsid, new) in after {
        let old = before
            .get(nsid)
            .map(|old| items::items(&old.surface()))
            .unwrap_or_default();
        for (path, item) in items::items(&new.surface()) {
            if item.is_stable() && !old.get(&path).is_some_and(Declared::is_stable) {
                let stability = items::describe(&item);
                verdict.stabilized.push(format!("{nsid}{path} {stability}"));
            }
        }
    }
    verdict
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn contracts(lexicons: &[serde_json::Value]) -> Contracts {
        let found = lexicons.iter().map(|lexicon| Contract {
            lexicon: lexicon.clone(),
            sidecar: None,
        });
        let mut contracts = Contracts::new();
        insert(&mut contracts, found.collect()).unwrap();
        contracts
    }

    fn unstable() -> serde_json::Value {
        json!({"lexicon": 1, "id": "x.kept", "defs": {"main": {
            "type": "object", "properties": {"a": {"type": "string"}}
        }}})
    }

    fn stable() -> serde_json::Value {
        let mut lexicon = unstable();
        lexicon["revision"] = json!(1);
        lexicon
    }

    #[test]
    fn only_an_unstable_contract_may_be_dropped() {
        let dropped = |lexicon| judge(&contracts(&[lexicon]), &Contracts::new()).violations;
        assert!(dropped(unstable()).is_empty());
        let refused = dropped(stable());
        assert!(
            matches!(refused.as_slice(), [line] if line.contains("no retirement path")),
            "{refused:?}"
        );
    }

    #[test]
    fn a_stable_contract_is_under_the_evolution_rules_and_an_unstable_one_is_not() {
        let changed = |mut lexicon: serde_json::Value| {
            let before = contracts(&[lexicon.clone()]);
            lexicon["defs"]["main"]["properties"] = json!({});
            judge(&before, &contracts(&[lexicon])).violations
        };
        assert!(changed(unstable()).is_empty());
        assert_eq!(changed(stable()).len(), 1);
    }

    #[test]
    fn each_newly_stable_contract_is_named() {
        let stabilized = |before: &Contracts| judge(before, &contracts(&[stable()])).stabilized;
        assert_eq!(stabilized(&contracts(&[unstable()])), ["x.kept since 1"]);
        assert_eq!(stabilized(&Contracts::new()), ["x.kept since 1"]);
        assert!(stabilized(&contracts(&[stable()])).is_empty());
    }

    /// Every contract is compared with its old version, wherever the base has it: the two that only
    /// moved pass, and what the branch did to the others is refused.
    #[test]
    fn a_contract_is_judged_against_a_base_from_before_it_moved() {
        for old in [
            "src/store",
            "src/store/schemas",
            "src/wire_surfaces/snapshot",
            "schemas/store",
        ] {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path();
            let write = |path: &str, text: &str| {
                let path = root.join(path);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, text).unwrap();
            };
            let lexicon = |nsid: &str, mut lexicon: serde_json::Value| {
                lexicon["id"] = json!(nsid);
                lexicon.to_string()
            };
            let sidecar = json!({"$ref": "#/$defs/Moved", "$defs": {"Moved": {
                "type": "object", "properties": {"a": {"type": "string"}}
            }}})
            .to_string();
            let old = |path: &str| format!("{old}/{path}");
            write("src/store/Cargo.toml", "");
            write(&old("lexicons/x.moved.json"), &lexicon("x.moved", stable()));
            write(&old("sidecars/x.moved.schema.json"), &sidecar);
            write(&old("lexicons/x.free.json"), &lexicon("x.free", unstable()));
            write(
                &old("lexicons/x.broken.json"),
                &lexicon("x.broken", stable()),
            );
            write(
                &old("lexicons/x.dropped.json"),
                &lexicon("x.dropped", stable()),
            );
            git(root, &["init", "--quiet", "--initial-branch=trunk"]).unwrap();
            git(root, &["add", "--all"]).unwrap();
            let identity = ["-c", "user.name=test", "-c", "user.email=test@example.org"];
            let commit = ["commit", "--quiet", "--no-verify", "--message=test"];
            git(root, &[&identity[..], &commit[..]].concat()).unwrap();

            std::fs::remove_dir_all(root.join(old("lexicons"))).unwrap();
            std::fs::remove_dir_all(root.join(old("sidecars"))).unwrap();
            let mut broken = stable();
            broken["defs"]["main"]["properties"] = json!({});
            write(
                "src/store/schemas/lexicons/x.moved.json",
                &lexicon("x.moved", stable()),
            );
            write("src/store/schemas/sidecars/x.moved.schema.json", &sidecar);
            write(
                "src/store/schemas/lexicons/x.free.json",
                &lexicon("x.free", unstable()),
            );
            write(
                "src/store/schemas/lexicons/x.broken.json",
                &lexicon("x.broken", broken),
            );
            git(root, &["add", "--all"]).unwrap();

            let before = changed_since(root, "HEAD").unwrap();
            let after = checked_in(root).unwrap();
            let verdict = judge(&before, &after);
            let refused: Vec<_> = verdict
                .violations
                .iter()
                .map(|line| line.split([':', '#']).next().unwrap())
                .collect();
            assert_eq!(
                refused,
                ["x.broken", "x.dropped"],
                "{:?}",
                verdict.violations
            );
            // An item with no old version would count as newly stable.
            assert!(verdict.stabilized.is_empty(), "{:?}", verdict.stabilized);
        }
    }

    #[test]
    fn contracts_without_their_crate_are_refused() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("src/gone/schemas/lexicons")).unwrap();
        let error = checked_in(root.path()).unwrap_err().to_string();
        assert!(error.contains("no crate at"), "{error}");
    }

    #[test]
    fn an_nsid_has_one_owner() {
        let twice = vec![
            Contract {
                lexicon: unstable(),
                sidecar: None,
            },
            Contract {
                lexicon: unstable(),
                sidecar: None,
            },
        ];
        assert!(insert(&mut Contracts::new(), twice).is_err());
    }
}
