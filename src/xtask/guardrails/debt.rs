//! Keeps a branch from adding legacy debt.
//!
//! `LEGACY_DEBT` marks code that was there before the rule it breaks. New code has no such excuse,
//! but nothing in one checkout tells old from new, so the policies are compared with the commit the
//! branch left the trunk at. Totals per rule are compared, not single exemptions: moving a file, or
//! splitting a crate, moves its exemptions too.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;

use crate::guardrails::policy::Exemption;
use crate::guardrails::policy::Reason;
use crate::guardrails::records::git;
use crate::interlude::*;

/// The part of a policy the comparison needs. The trunk's policies may have fields this version
/// no longer has.
#[derive(Default, Deserialize)]
struct Exemptions {
    #[serde(default)]
    exemptions: Vec<Exemption>,
}

impl Exemptions {
    fn add_debt(&self, totals: &mut BTreeMap<String, usize>) {
        for exemption in &self.exemptions {
            if exemption.class == Reason::LegacyDebt {
                *totals.entry(exemption.code.clone()).or_default() += exemption.ceiling;
            }
        }
    }
}

pub fn check(root: &Path, trunk: &str) -> Res<bool> {
    let base = git(root, &["merge-base", "HEAD", trunk])
        .wrap_err_with(|| format!("finding where this branch left `{trunk}`"))?;
    let base = base.trim();
    // A policy that did not change adds the same to both totals.
    let changed = |filter: &str| {
        git(
            root,
            &[
                "diff",
                "--name-only",
                "--no-renames",
                filter,
                base,
                "--",
                ":(glob)**/guardrails.toml",
            ],
        )
    };
    let mut before = BTreeMap::new();
    for path in changed("--diff-filter=MD")?.lines() {
        let text = git(root, &["show", &format!("{base}:{path}")])?;
        toml::from_str::<Exemptions>(&text)?.add_debt(&mut before);
    }
    let mut after = BTreeMap::new();
    for path in changed("--diff-filter=MA")?.lines() {
        let text = std::fs::read_to_string(root.join(path))?;
        toml::from_str::<Exemptions>(&text)?.add_debt(&mut after);
    }
    let risen = risen(&before, &after);
    for (code, added) in &risen {
        println!(
            "ERROR_NEW_DEBT [{code}]: this branch adds {added} to the `LEGACY_DEBT` ceilings; fix the new code, or classify the exemption by the reason it is right"
        );
    }
    Ok(risen.is_empty())
}

fn risen<'a>(
    before: &BTreeMap<String, usize>,
    after: &'a BTreeMap<String, usize>,
) -> BTreeMap<&'a str, usize> {
    after
        .iter()
        .filter_map(|(code, total)| {
            let added = total.saturating_sub(before.get(code).copied().unwrap_or(0));
            (added > 0).then_some((code.as_str(), added))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn totals(policies: &[&str]) -> BTreeMap<String, usize> {
        let mut totals = BTreeMap::new();
        for policy in policies {
            toml::from_str::<Exemptions>(policy)
                .unwrap()
                .add_debt(&mut totals);
        }
        totals
    }

    fn policy(path: &str, ceiling: usize, class: &str) -> String {
        format!(
            r#"
            role = "a field the trunk still has"
            [[exemptions]]
            code = "ERROR_INLINE_SQL"
            path = "{path}"
            symbol = "module"
            ceiling = {ceiling}
            class = "{class}"
            reason = "r"
            reference = "r"
            "#
        )
    }

    #[test]
    fn debt_may_move_or_fall_but_not_rise() {
        let before = totals(&[&policy("src/a/lib.rs", 3, "LEGACY_DEBT")]);
        let moved = totals(&[
            &policy("src/b/lib.rs", 2, "LEGACY_DEBT"),
            &policy("src/c/lib.rs", 1, "LEGACY_DEBT"),
        ]);
        assert!(risen(&before, &moved).is_empty());

        let more = totals(&[
            &policy("src/a/lib.rs", 3, "LEGACY_DEBT"),
            &policy("src/b/lib.rs", 2, "LEGACY_DEBT"),
        ]);
        assert_eq!(risen(&before, &more), [("ERROR_INLINE_SQL", 2)].into());

        let justified = totals(&[
            &policy("src/a/lib.rs", 3, "LEGACY_DEBT"),
            &policy("src/b/lib.rs", 2, "ARCHITECTURAL_EXCEPTION"),
        ]);
        assert!(risen(&before, &justified).is_empty());
    }
}
