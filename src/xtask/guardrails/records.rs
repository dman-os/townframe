//! Decision records: the ADRs in `docs/adrs` and the FDRs in `docs/fdrs`.
//!
//! A record is named by its date and topic (`2026-12-01-drawers-on-keyline.md`) and cited by the
//! topic (`ADR drawers-on-keyline §4`), so two branches can each write one without picking the
//! same number. Records written before 2026-12-26 were numbered; the number stays in their
//! `alias`, because shipped migrations, commits and pull requests cite it.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use utils_rs::prelude::Res;

use crate::guardrails::Finding;
use crate::guardrails::repository::output;

const DIRECTORIES: [&str; 2] = ["docs/adrs", "docs/fdrs"];
const STATUSES: [&str; 6] = [
    "draft",
    "proposed",
    "accepted",
    "deferred",
    "rejected",
    "superseded",
];
const RELATIONS: [&str; 4] = ["supersedes", "superseded_by", "amends", "related"];
/// The files whose text can cite a record.
const CITING: [&str; 14] = [
    "css", "json", "kt", "kts", "md", "nix", "qnt", "rs", "sql", "toml", "ts", "wit", "yaml", "yml",
];

#[derive(Debug, Clone, PartialEq, Eq)]
struct Record {
    path: String,
    slug: String,
    fields: BTreeMap<String, String>,
}

impl Record {
    fn relation(&self, name: &str) -> impl Iterator<Item = &str> {
        self.fields
            .get(name)
            .into_iter()
            .flat_map(|list| list.trim_matches(['[', ']']).split(','))
            .map(str::trim)
            .filter(|slug| !slug.is_empty())
    }

    fn field(&self, name: &str) -> &str {
        self.fields.get(name).map_or("", String::as_str)
    }
}

/// `2026-12-01-drawers-on-keyline` → (`2026-12-01`, `drawers-on-keyline`).
fn split_name(stem: &str) -> Option<(&str, &str)> {
    let (date, slug) = (stem.get(..10)?, stem.get(10..)?.strip_prefix('-')?);
    let dated = date.bytes().enumerate().all(|(index, byte)| match index {
        4 | 7 => byte == b'-',
        _ => byte.is_ascii_digit(),
    });
    // Two words at least, so that a citation by name is recognisable in prose.
    let named = slug.contains('-')
        && slug.split('-').all(|word| {
            !word.is_empty()
                && word
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        });
    (dated && named).then_some((date, slug))
}

/// The `key: value` lines between the opening and closing `---`.
fn front_matter(text: &str) -> Option<BTreeMap<String, String>> {
    let (block, _) = text.strip_prefix("---\n")?.split_once("\n---\n")?;
    block
        .lines()
        .map(|line| {
            let (key, value) = line.split_once(": ")?;
            Some((key.to_string(), value.trim().to_string()))
        })
        .collect()
}

/// Reads one record, reporting what is wrong with its name and front matter.
fn read(path: &str, text: &str, findings: &mut Vec<Finding>) -> Option<Record> {
    let stem = path.rsplit('/').next()?.strip_suffix(".md")?;
    let Some((date, slug)) = split_name(stem) else {
        findings.push(Finding::new(
            "ERROR_RECORD_NAME",
            path,
            stem,
            1,
            "name a record YYYY-MM-DD-two-or-more-words.md; it has no number",
        ));
        return None;
    };
    let mut metadata = |symbol: &str, message: String| {
        findings.push(Finding::new(
            "ERROR_RECORD_METADATA",
            path,
            symbol,
            1,
            message,
        ));
    };
    let Some(fields) = front_matter(text) else {
        metadata(
            "front matter",
            "open with a `---` block of `key: value` lines: status, date, and the relations that apply"
                .into(),
        );
        return None;
    };
    for key in fields.keys() {
        if !["status", "date", "alias"].contains(&key.as_str())
            && !RELATIONS.contains(&key.as_str())
        {
            metadata(key, format!("unknown field `{key}`"));
        }
    }
    let record = Record {
        path: path.into(),
        slug: slug.into(),
        fields,
    };
    let status = record.field("status");
    if !STATUSES.contains(&status) {
        metadata(
            "status",
            format!("status is `{status}`; use one of {}", STATUSES.join(", ")),
        );
    }
    if record.field("date") != date {
        metadata("date", format!("date must be the file name's, {date}"));
    }
    if (status == "superseded") != record.fields.contains_key("superseded_by") {
        metadata(
            "superseded_by",
            "a superseded record names its successor in `superseded_by`, and only that one does"
                .into(),
        );
    }
    // The prose may say more about the status (who, when, which part), but not something else.
    let said = text
        .lines()
        .find_map(|line| line.trim_start_matches("- ").strip_prefix("**Status:** "))
        .and_then(|rest| rest.trim_start_matches('*').split_whitespace().next())
        .map(|word| {
            word.trim_matches(|symbol: char| !symbol.is_alphabetic())
                .to_lowercase()
        })
        .filter(|word| STATUSES.contains(&word.as_str()));
    if let Some(said) = said
        && said != status
    {
        metadata(
            "status",
            format!("the front matter says `{status}` and the Status paragraph says `{said}`"),
        );
    }
    Some(record)
}

/// Relations that name no record, and identities two records claim.
fn check_set(records: &[Record], findings: &mut Vec<Finding>) {
    let mut names: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for record in records {
        names.entry(&record.slug).or_default().push(&record.path);
        if let Some(alias) = record.fields.get("alias") {
            names.entry(alias).or_default().push(&record.path);
        }
    }
    for (name, paths) in &names {
        if let [first, .., _] = paths[..] {
            findings.push(Finding::new(
                "ERROR_RECORD_NAME",
                first,
                name,
                1,
                format!("two records answer to `{name}`: {}", paths.join(", ")),
            ));
        }
    }
    for record in records {
        for relation in RELATIONS {
            for slug in record.relation(relation) {
                if !names.contains_key(slug) || slug == record.slug {
                    findings.push(Finding::new(
                        "ERROR_RECORD_METADATA",
                        &record.path,
                        relation,
                        1,
                        format!("`{relation}` names `{slug}`, which is not another record here"),
                    ));
                }
            }
        }
    }
}

/// Every record a line cites: `ADR 012`, `ADRs 060–063`, `ADR drawers-on-keyline`. Numbers come
/// back as the alias they stand for. A name is recognised by its hyphen.
fn citations(line: &str) -> Vec<String> {
    let mut found = Vec::new();
    for kind in ["ADR", "FDR"] {
        for (at, _) in line.match_indices(kind) {
            if line[..at].ends_with(|before: char| before.is_alphanumeric()) {
                continue;
            }
            let rest = &line[at + kind.len()..];
            let mut rest = rest.strip_prefix('s').unwrap_or(rest);
            rest = rest.strip_prefix([' ', '-']).unwrap_or(rest);
            let name_length = rest
                .find(|symbol: char| {
                    !(symbol.is_ascii_lowercase() || symbol.is_ascii_digit() || symbol == '-')
                })
                .unwrap_or(rest.len());
            let name = rest[..name_length].trim_end_matches('-');
            if name.contains('-') && name.starts_with(|first: char| first.is_ascii_lowercase()) {
                found.push(name.to_string());
                continue;
            }
            while let Some(number) = rest.get(..3)
                && number.bytes().all(|byte| byte.is_ascii_digit())
                && !rest[3..].starts_with(|after: char| after.is_alphanumeric())
            {
                found.push(format!("{kind} {number}"));
                let Some(next) = [", and ", ", ", " and ", " to ", "/", "–", "-"]
                    .into_iter()
                    .find_map(|separator| rest[3..].strip_prefix(separator))
                else {
                    break;
                };
                rest = next;
            }
        }
    }
    found
}

pub fn git(root: &Path, arguments: &[&str]) -> Res<String> {
    let bytes = output(Command::new("git").current_dir(root).args(arguments))?;
    Ok(String::from_utf8(bytes)?)
}

fn load(root: &Path, findings: &mut Vec<Finding>) -> Res<Vec<Record>> {
    let mut records = Vec::new();
    for directory in DIRECTORIES {
        for entry in std::fs::read_dir(root.join(directory))? {
            let path = entry?.path();
            if path.extension().is_some_and(|extension| extension == "md") {
                let name = crate::guardrails::repository::relative(root, &path)?;
                records.extend(read(&name, &std::fs::read_to_string(&path)?, findings));
            }
        }
    }
    records.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(records)
}

pub fn scan(root: &Path) -> Res<Vec<Finding>> {
    let mut findings = Vec::new();
    let records = load(root, &mut findings)?;
    check_set(&records, &mut findings);
    // A record that exists only as a file in one worktree is lost with the worktree: ADR 004
    // survived only in the transcript of the session that wrote it.
    let untracked = git(
        root,
        &[
            "ls-files",
            "--others",
            "--exclude-standard",
            "--",
            DIRECTORIES[0],
            DIRECTORIES[1],
        ],
    )?;
    for path in untracked.lines() {
        findings.push(Finding::new(
            "ERROR_RECORD_UNTRACKED",
            path,
            "document",
            1,
            "commit this record; until then it exists only in this worktree",
        ));
    }
    let known: BTreeSet<&str> = records
        .iter()
        .flat_map(|record| [record.slug.as_str(), record.field("alias")])
        .collect();
    for path in git(root, &["ls-files", "-z"])?.split_terminator('\0') {
        let file = root.join(path);
        let cites = file
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| CITING.contains(&extension));
        // A tracked file can be deleted, or be a link, in the working tree.
        if !cites || !file.is_file() || path == "src/xtask/guardrails/records.rs" {
            continue;
        }
        let mut missing = BTreeMap::new();
        for (index, line) in std::fs::read_to_string(&file)?.lines().enumerate() {
            for name in citations(line) {
                if !known.contains(name.as_str()) {
                    missing.entry(name).or_insert(index + 1);
                }
            }
        }
        findings.extend(missing.into_iter().map(|(name, line)| {
            Finding::new(
                "ERROR_RECORD_CITATION",
                path,
                &name,
                line,
                format!("`{name}` is not a record in docs/adrs or docs/fdrs; if this is prose, reword it"),
            )
        }));
    }
    Ok(findings)
}

/// Prints the records with the relations each one's file cannot show: who amends it.
pub fn list(root: &Path, status: Option<&str>) -> Res<()> {
    let records = load(root, &mut Vec::new())?;
    for record in &records {
        if status.is_some_and(|wanted| wanted != record.field("status")) {
            continue;
        }
        println!(
            "{:<11} {} {} {}",
            record.field("status"),
            record.path,
            record.field("alias"),
            records
                .iter()
                .filter(|other| other.relation("amends").any(|slug| slug == record.slug))
                .map(|other| format!("[amended by {}]", other.slug))
                .collect::<Vec<_>>()
                .join(" ")
        );
    }
    Ok(())
}

/// Prints the records other branches hold and this one never has: the ones a branch cleanup or
/// a rewrite would lose. A branch is judged by the topics of its files, so a renumbered or
/// redated record does not show up.
pub fn stranded(root: &Path) -> Res<()> {
    fn topic(path: &str) -> Option<&str> {
        let stem = path.rsplit('/').next()?.strip_suffix(".md")?;
        Some(split_name(stem).map_or_else(
            || stem.trim_start_matches(|symbol: char| symbol.is_ascii_digit() || symbol == '-'),
            |(_, slug)| slug,
        ))
    }
    let history = git(
        root,
        &[
            "log",
            "--no-renames",
            "--diff-filter=A",
            "--format=",
            "--name-only",
            "HEAD",
            "--",
            DIRECTORIES[0],
            DIRECTORIES[1],
        ],
    )?;
    let here: BTreeSet<&str> = history.lines().filter_map(topic).collect();
    let mut elsewhere: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let refs = git(
        root,
        &[
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads",
            "refs/remotes",
        ],
    )?;
    for name in refs.lines() {
        let paths = git(
            root,
            &[
                "ls-tree",
                "-r",
                "--name-only",
                name,
                "--",
                DIRECTORIES[0],
                DIRECTORIES[1],
            ],
        )?;
        for path in paths.lines() {
            if topic(path).is_some_and(|topic| !here.contains(topic)) {
                elsewhere.entry(path.into()).or_default().push(name.into());
            }
        }
    }
    for (path, branches) in elsewhere {
        println!("{path} ({} branches, e.g. {})", branches.len(), branches[0]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn codes(findings: &[Finding]) -> Vec<(&str, &str)> {
        findings
            .iter()
            .map(|finding| (finding.code.as_str(), finding.symbol.as_str()))
            .collect()
    }

    #[test]
    fn a_line_cites_numbers_ranges_and_names() {
        let cases: [(&str, Vec<&str>); 6] = [
            ("(ADR 012 §3)", vec!["ADR 012"]),
            (
                "ADRs 060–063, ADR 070",
                vec!["ADR 060", "ADR 063", "ADR 070"],
            ),
            (
                "ADRs 019, 022 and 026",
                vec!["ADR 019", "ADR 022", "ADR 026"],
            ),
            ("FDR 006/ADR 032", vec!["ADR 032", "FDR 006"]),
            ("ADR drawers-on-keyline §4", vec!["drawers-on-keyline"]),
            ("ADR 2026, an ADR, ADR-like, XADR 001", vec![]),
        ];
        for (line, expected) in cases {
            assert_eq!(citations(line), expected, "{line}");
        }
    }

    #[test]
    fn a_record_needs_a_dated_name_and_agreeing_metadata() {
        let good = "---\nstatus: accepted\ndate: 2026-12-01\n---\n\n# T\n\n**Status:** Accepted in direction.\n";
        for (path, text, expected) in [
            (
                "docs/adrs/2026-12-01-good-name.md",
                good.to_string(),
                vec![],
            ),
            (
                "docs/adrs/093-good-name.md",
                good.to_string(),
                vec![("ERROR_RECORD_NAME", "093-good-name")],
            ),
            (
                "docs/adrs/2026-12-01-lenses.md",
                good.to_string(),
                vec![("ERROR_RECORD_NAME", "2026-12-01-lenses")],
            ),
            (
                "docs/adrs/2026-12-02-good-name.md",
                good.to_string(),
                vec![("ERROR_RECORD_METADATA", "date")],
            ),
            (
                "docs/adrs/2026-12-01-good-name.md",
                good.replace("status: accepted", "status: proposed"),
                vec![("ERROR_RECORD_METADATA", "status")],
            ),
            (
                "docs/adrs/2026-12-01-good-name.md",
                good.replace("status: accepted", "status: superseded")
                    .replace("Accepted in direction", "Superseded"),
                vec![("ERROR_RECORD_METADATA", "superseded_by")],
            ),
            (
                "docs/adrs/2026-12-01-good-name.md",
                "# T\n\n**Status:** Accepted.\n".into(),
                vec![("ERROR_RECORD_METADATA", "front matter")],
            ),
        ] {
            let mut findings = Vec::new();
            read(path, &text, &mut findings);
            assert_eq!(codes(&findings), expected, "{path}\n{text}");
        }
    }

    #[test]
    fn a_set_rejects_shared_identities_and_relations_to_nothing() {
        let record = |path: &str, fields: &[(&str, &str)]| Record {
            path: path.into(),
            slug: path.into(),
            fields: fields
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        };
        let mut findings = Vec::new();
        check_set(
            &[
                record("one-a", &[("alias", "ADR 039"), ("amends", "[two-b]")]),
                record(
                    "two-b",
                    &[("alias", "ADR 039"), ("related", "[one-a, gone-c]")],
                ),
            ],
            &mut findings,
        );
        assert_eq!(
            codes(&findings),
            [
                ("ERROR_RECORD_NAME", "ADR 039"),
                ("ERROR_RECORD_METADATA", "related")
            ]
        );
    }
}
