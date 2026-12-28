use std::collections::BTreeMap;
use std::path::Path;

use pulldown_cmark::Event;
use pulldown_cmark::LinkType;
use pulldown_cmark::Parser;
use pulldown_cmark::Tag;
use utils_rs::prelude::Res;

use crate::guardrails::Finding;
use crate::guardrails::records::git;
use crate::guardrails::repository::files;
use crate::guardrails::repository::relative;

pub fn scan(root: &Path) -> Res<Vec<Finding>> {
    let mut findings = Vec::new();
    for path in files(&root.join("docs"))? {
        if path.extension().is_none_or(|extension| extension != "md") {
            continue;
        }
        if path == root.join("docs/DEVDOC/log.md") {
            continue;
        }
        let name = relative(root, &path)?;
        let text = std::fs::read_to_string(&path)?;
        findings.extend(links(root, &path, &text)?);
        if name.starts_with("docs/scratch/") {
            for field in ["Status:", "Owner:", "Updated:", "Scope:"] {
                if !text.lines().take(25).any(|line| line.starts_with(field)) {
                    findings.push(Finding::new(
                        "ERROR_DOC_METADATA",
                        &name,
                        field,
                        1,
                        format!(
                            "scratch notes need {field} in the first 25 lines; distinguish decisions from proposals"
                        ),
                    ));
                }
            }
        }
    }
    for name in git(root, &["ls-files", "-z", "*.md"])?.split_terminator('\0') {
        // A tracked file can be deleted in the working tree.
        if is_guide(name) && root.join(name).is_file() {
            let text = std::fs::read_to_string(root.join(name))?;
            findings.extend(guide(root, name, &text)?);
        }
    }
    let agents_md = root.join("AGENTS.md");
    if agents_md.is_file() {
        let agents_text = std::fs::read_to_string(&agents_md)?;
        let skills_dir = root.join(".agents/skills");
        if skills_dir.is_dir() {
            for entry in std::fs::read_dir(&skills_dir)? {
                let entry = entry?;
                let path = entry.path();
                if path.is_dir() {
                    let skill_name = entry.file_name().to_string_lossy().to_string();
                    if !path.join("SKILL.md").is_file() {
                        findings.push(Finding::new(
                            "ERROR_SKILL_DOC",
                            "AGENTS.md",
                            &skill_name,
                            1,
                            format!(
                                "skill directory .agents/skills/{skill_name} is missing SKILL.md"
                            ),
                        ));
                    } else if !agents_text.contains(&skill_name) {
                        findings.push(Finding::new(
                            "ERROR_SKILL_DOC",
                            "AGENTS.md",
                            &skill_name,
                            1,
                            format!("skill `{skill_name}` is not referenced in AGENTS.md"),
                        ));
                    }
                }
            }
        }
    }
    findings.extend(crate::guardrails::records::scan(root)?);
    findings.sort();
    Ok(findings)
}

/// Whether `name` tells people or agents how to work here: the documents at the root, and every
/// `README.md` and `AGENTS.md`. The legacy daybook stack is off the validation path.
fn is_guide(name: &str) -> bool {
    let (directory, file) = name.rsplit_once('/').unwrap_or(("", name));
    let legacy = ["src/daybook_", "src/plug_"]
        .iter()
        .any(|prefix| name.starts_with(prefix));
    !legacy && (directory.is_empty() || matches!(file, "README.md" | "AGENTS.md"))
}

/// The most lines a guide may have. An agent reads these files whole before it starts, so each line
/// costs every session. READMEs are read on demand and have no limit.
fn line_budget(name: &str) -> Option<usize> {
    match name {
        "AGENTS.md" | "CONTRIBUTING.md" => Some(120),
        _ if name.ends_with("/AGENTS.md") => Some(40),
        _ => None,
    }
}

fn guide(root: &Path, name: &str, text: &str) -> Res<Vec<Finding>> {
    // `scan` reads the links of everything under `docs/` already.
    let mut findings = if name.starts_with("docs/") {
        Vec::new()
    } else {
        links(root, &root.join(name), text)?
    };
    let lines = text.lines().count();
    if let Some(limit) = line_budget(name).filter(|limit| lines > *limit) {
        findings.push(Finding {
            actual: lines,
            limit,
            ..Finding::new(
                "ERROR_DOC_LENGTH",
                name,
                "document",
                limit + 1,
                "move what only some work needs to the README.md, AGENTS.md or skill beside that work, and link it",
            )
        });
    }
    Ok(findings)
}

pub fn links(root: &Path, path: &Path, text: &str) -> Res<Vec<Finding>> {
    let mut findings: BTreeMap<String, Finding> = BTreeMap::new();
    for (event, span) in Parser::new(text).into_offset_iter() {
        if let Event::Start(
            Tag::Link {
                dest_url,
                link_type,
                ..
            }
            | Tag::Image {
                dest_url,
                link_type,
                ..
            },
        ) = event
        {
            if matches!(link_type, LinkType::Autolink | LinkType::Email) {
                continue;
            }
            let target = dest_url.split(['#', '?']).next().unwrap_or_default();
            if target.is_empty() || target.starts_with('/') || target.contains(':') {
                continue;
            }
            let target_path = path.parent().expect("document parent").join(target);
            if !target_path.exists() {
                let line = text[..span.start]
                    .bytes()
                    .filter(|byte| *byte == b'\n')
                    .count()
                    + 1;
                findings.entry(target.to_string()).or_insert(Finding::new(
                    "ERROR_DOC_LINK",
                    &relative(root, path)?,
                    target,
                    line,
                    "relative link target does not exist; fix it or explicitly classify historical debt",
                ));
            }
        }
    }
    Ok(findings.into_values().collect())
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn guides_are_the_root_documents_and_every_readme_and_agents_file() {
        for (name, expected) in [
            ("AGENTS.md", true),
            ("THIRD_PARTY_NOTICES.md", true),
            ("x/README.md", true),
            ("src/big_hive/AGENTS.md", true),
            ("docs/README.md", true),
            ("src/big_hive/public.md", false),
            ("src/big_hive/OLD_README.md", false),
            ("src/daybook_core/README.md", false),
            ("src/plug_dledger/AGENTS.md", false),
        ] {
            assert_eq!(is_guide(name), expected, "{name}");
        }
    }

    #[test]
    fn a_guide_is_held_to_its_line_budget() {
        let root = tempfile::tempdir().unwrap();
        for (name, limit) in [
            ("AGENTS.md", Some(120)),
            ("CONTRIBUTING.md", Some(120)),
            ("src/big_hive/AGENTS.md", Some(40)),
            ("docs/AGENTS.md", Some(40)),
            ("README.md", None),
            ("src/README.md", None),
        ] {
            let check = |lines: usize| {
                guide(root.path(), name, &"line\n".repeat(lines))
                    .unwrap()
                    .into_iter()
                    .map(|finding| (finding.code, finding.actual, finding.limit))
                    .collect::<Vec<_>>()
            };
            let Some(limit) = limit else {
                assert_eq!(check(1000), [], "{name}");
                continue;
            };
            assert_eq!(check(limit), [], "{name}");
            assert_eq!(
                check(limit + 1),
                [("ERROR_DOC_LENGTH".to_string(), limit + 1, limit)],
                "{name}"
            );
        }
    }

    #[test]
    fn a_guide_links_only_to_what_exists_beside_it() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("src/foo")).unwrap();
        std::fs::write(root.path().join("src/foo/lib.rs"), "").unwrap();
        let text = "[a](lib.rs#L1) [b](../foo) [c](https://example.org) [d](#here)\n\n[e](gone.rs) [f](../../gone.md#x)\n";
        let found = |name: &str| {
            guide(root.path(), name, text)
                .unwrap()
                .into_iter()
                .map(|finding| (finding.code, finding.symbol, finding.line))
                .collect::<Vec<_>>()
        };
        let broken = |symbol: &str| ("ERROR_DOC_LINK".to_string(), symbol.to_string(), 3);
        assert_eq!(
            found("src/foo/README.md"),
            [broken("../../gone.md"), broken("gone.rs")]
        );
        assert_eq!(
            found("docs/README.md"),
            [],
            "the walk over `docs/` reports these"
        );
    }
}
