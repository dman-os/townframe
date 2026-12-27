use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;

use crate::guardrails::Finding;
use crate::interlude::*;

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub version: u32,
    pub dependency_reason: String,
    pub allowed_dependencies: BTreeSet<String>,
    /// Crates of this repository that only the package's tests, benches and examples use.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub allowed_dev_dependencies: BTreeSet<String>,
    /// The crates whose library or build script may depend on this one. Tests may use any crate, so
    /// an empty list also fits a crate that is there for tests.
    pub allowed_dependents: Dependents,
    #[serde(default, skip_serializing_if = "Api::is_default")]
    pub api: Api,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exemptions: Vec<Exemption>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub migrations: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub builds: BTreeMap<String, super::matrix::Build>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(
    untagged,
    expecting = "expected a list of crate names, or \"any\" for a foundation"
)]
pub enum Dependents {
    Only(BTreeSet<String>),
    Any(AnyCrate),
}

/// The word `"any"`, which an untagged enum can only take as a type of its own.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AnyCrate {
    Any,
}

impl Default for Dependents {
    fn default() -> Self {
        Self::Only(BTreeSet::new())
    }
}

/// Every package that another can link keeps its public API in `public.md`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Api {
    /// Crates from outside the repository whose types the public API may name. Upgrading one of
    /// them can break a caller, so exposing another is a decision and `api --bless` never adds it.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub external_crates: BTreeSet<String>,
    /// Why the package keeps no `public.md`. It is for code nobody builds against, such as the
    /// fixtures of one test suite.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opt_out: Option<String>,
}

impl Api {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Exemption {
    pub code: String,
    pub path: String,
    pub symbol: String,
    pub ceiling: usize,
    pub class: Reason,
    pub reason: String,
    pub reference: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Reason {
    LegacyDebt,
    Generated,
    ContractTest,
    /// Test code of a database driver whose subject is the SQL text itself (statement parsing,
    /// transaction control, batch execution): the statements are the test's input, so they stay
    /// inline. Only `ERROR_INLINE_SQL` may carry it, and only in test code.
    DriverTest,
    SingleWriterActor,
    ArchitecturalException,
}

impl Policy {
    pub fn validate(&self) -> Res<()> {
        eyre::ensure!(
            self.version == 1,
            "unsupported guardrail policy version {}",
            self.version
        );
        eyre::ensure!(
            !self.dependency_reason.trim().is_empty(),
            "dependency policy needs a reason"
        );
        eyre::ensure!(
            self.api.opt_out.as_ref().is_none_or(
                |reason| !reason.trim().is_empty() && self.api.external_crates.is_empty()
            ),
            "`[api] opt_out` states a reason, and leaves no `external_crates` to check"
        );
        let mut selectors = BTreeSet::new();
        for exemption in &self.exemptions {
            eyre::ensure!(
                !exemption.reason.trim().is_empty() && !exemption.reference.trim().is_empty(),
                "exemption {}:{} needs a reason and reference",
                exemption.path,
                exemption.symbol
            );
            eyre::ensure!(
                selectors.insert((&exemption.code, &exemption.path, &exemption.symbol)),
                "duplicate exemption {}:{} {}",
                exemption.path,
                exemption.symbol,
                exemption.code
            );
            eyre::ensure!(exemption.ceiling > 0, "exemption ceiling must be positive");
            eyre::ensure!(
                exemption.class != Reason::DriverTest
                    || (exemption.code == "ERROR_INLINE_SQL"
                        && (exemption.symbol.split("::").any(|part| part == "tests")
                            || exemption.path.split('/').any(|part| {
                                part == "tests" || part.strip_suffix(".rs") == Some("tests")
                            }))),
                "exemption {}:{}: DRIVER_TEST covers only inline SQL in test code",
                exemption.path,
                exemption.symbol
            );
            eyre::ensure!(
                !exemption.path.contains('*') && !exemption.symbol.contains('*'),
                "wildcard exemptions are not permitted"
            );
        }
        Ok(())
    }

    pub fn apply(&self, path: &str, findings: &[Finding]) -> Res<Vec<Finding>> {
        self.validate()?;
        let mut remaining = findings.to_vec();
        let mut stale = Vec::new();
        for exemption in &self.exemptions {
            let matching = remaining.iter().position(|finding| {
                finding.code == exemption.code
                    && finding.path == exemption.path
                    && finding.symbol == exemption.symbol
            });
            if let Some(index) = matching {
                if remaining[index].actual == exemption.ceiling {
                    remaining.remove(index);
                } else if remaining[index].actual < exemption.ceiling {
                    stale.push(Finding::new(
                        "ERROR_STALE_EXEMPTION",
                        path,
                        &exemption.symbol,
                        1,
                        format!(
                            "{}:{} improved; lower the ceiling to {} or remove the exemption",
                            exemption.path, exemption.code, remaining[index].actual
                        ),
                    ));
                    remaining.remove(index);
                } else {
                    remaining[index].limit = exemption.ceiling;
                    remaining[index].message = format!(
                        "{}; legacy ceiling exceeded, do not broaden the exemption automatically",
                        remaining[index].message
                    );
                }
            } else {
                stale.push(Finding::new(
                    "ERROR_STALE_EXEMPTION",
                    path,
                    &exemption.symbol,
                    1,
                    format!(
                        "remove unused exemption {}:{}",
                        exemption.path, exemption.code
                    ),
                ));
            }
        }
        remaining.extend(stale);
        Ok(remaining)
    }

    pub fn ratchet(&mut self, findings: &[Finding]) -> usize {
        let mut lowered = 0;
        self.exemptions.retain_mut(|exemption| {
            if let Some(finding) = findings.iter().find(|finding| {
                finding.code == exemption.code
                    && finding.path == exemption.path
                    && finding.symbol == exemption.symbol
            }) {
                if finding.actual < exemption.ceiling {
                    exemption.ceiling = finding.actual;
                    lowered += 1;
                }
                true
            } else {
                lowered += 1;
                false
            }
        });
        lowered
    }
}
