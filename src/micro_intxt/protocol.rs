//! The forge service's typed read contract, as intxt calls it over `dispatch.local`: the two
//! procedures `org.example.forges.listPullRequests` and `getPullRequest`, their wire types
//! (matching the Lexicons the service publishes), and the errors they answer. Intxt holds no
//! network access; these calls reach the forge service on the node, which owns `#net`.
use clay_mdk::method_core::ContextError;
use serde::Deserialize;
use serde::Serialize;

/// Where a repository lives on a forge. `path` is its human locator (`owner/name`); a forge's
/// numeric id travels on [`Repo::id`] so a rename stays distinct from a new repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RepoLocator {
    pub forge: String,
    pub instance: String,
    pub path: String,
}

impl RepoLocator {
    pub(crate) fn github(path: &str) -> Self {
        Self {
            forge: "github".to_owned(),
            instance: "github.com".to_owned(),
            path: path.to_owned(),
        }
    }
}

/// A repository the forge identified: the locator plus the forge's own id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Repo {
    pub forge: String,
    pub instance: String,
    pub path: String,
    pub id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Branch {
    #[serde(rename = "ref")]
    pub name: String,
    pub sha: String,
}

/// A change's head branch, with the repository it came from when a fork differs from the base.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Head {
    #[serde(rename = "ref")]
    pub name: String,
    pub sha: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum PullState {
    Open,
    Closed,
    Merged,
    Unknown,
}

impl PullState {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Merged => "merged",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PageRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub per_page: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl PageRequest {
    /// The first page of a listing; commits and files have a smaller default page than the
    /// list, so the readers ask for a page large enough for an ordinary change.
    pub(crate) fn first(per_page: u16) -> Self {
        Self {
            per_page: Some(per_page),
            cursor: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PullRequestSummary {
    pub repo: Repo,
    pub number: u64,
    pub title: String,
    pub state: PullState,
    pub draft: bool,
    pub head: Head,
    pub base: Branch,
    /// Who opened the change and when, as the forge states it. The Lexicon leaves all four out
    /// of what a summary must carry, so each is read as absent rather than as empty text.
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PullRequest {
    pub repo: Repo,
    pub number: u64,
    pub title: String,
    pub state: PullState,
    pub draft: bool,
    pub head: Head,
    pub base: Branch,
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub closed_at: Option<String>,
    #[serde(default)]
    pub merged_at: Option<String>,
    #[serde(default)]
    pub stats: Option<ChangeStats>,
    #[serde(default)]
    pub checks: Option<Checks>,
    /// What the read could not cover, as the service states it. Always present, even empty: a
    /// read that says nothing about its gaps is not a read.
    pub warnings: Vec<String>,
}

/// What the forge counted, each figure on its own: a forge that reports only some of them sends
/// only those.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ChangeStats {
    #[serde(default)]
    pub additions: Option<u64>,
    #[serde(default)]
    pub deletions: Option<u64>,
    #[serde(default)]
    pub changed_files: Option<u64>,
    #[serde(default)]
    pub commits: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ChecksState {
    Pending,
    Success,
    Failure,
    Unknown,
}

impl ChecksState {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Checks {
    pub state: ChecksState,
    #[serde(default)]
    pub total: Option<u64>,
    #[serde(default)]
    pub failed: Option<u64>,
    #[serde(default)]
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Commit {
    pub sha: String,
    pub message: String,
    pub parents: Vec<String>,
    #[serde(default)]
    pub author: Option<CommitAuthor>,
    #[serde(default)]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CommitAuthor {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub login: Option<String>,
    #[serde(default)]
    pub date: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CommitPage {
    pub items: Vec<Commit>,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum FileStatus {
    Added,
    Modified,
    Removed,
    Renamed,
    Copied,
    Changed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum PatchState {
    /// The forge returned a patch for this file.
    Inline,
    /// Lines changed, but the forge omitted the hunks (too large or binary-like).
    Omitted,
    /// No lines changed: binary, a pure rename or a mode change.
    None,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FileChange {
    pub path: String,
    #[serde(default)]
    pub previous_path: Option<String>,
    pub status: FileStatus,
    #[serde(default)]
    pub additions: Option<u64>,
    #[serde(default)]
    pub deletions: Option<u64>,
    #[serde(default)]
    pub sha: Option<String>,
    pub patch_state: PatchState,
    #[serde(default)]
    pub patch: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FilePage {
    pub items: Vec<FileChange>,
    #[serde(default)]
    pub cursor: Option<String>,
}

// ── Request and answer types ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListPullRequests {
    pub repo: RepoLocator,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<ListState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<PageRequest>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ListState {
    Open,
    Closed,
    All,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct SummaryPage {
    pub items: Vec<PullRequestSummary>,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GetPullRequest {
    pub repo: RepoLocator,
    pub number: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub commits: PageRequest,
    pub files: PageRequest,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PullRequestChange {
    pub pull_request: PullRequest,
    pub commits: CommitPage,
    pub files: FilePage,
}

/// The forge service's errors (and the dispatch/context errors a node method also answers),
/// matching the externally tagged `operationError` the service writes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
pub(crate) enum ForgeReadError {
    #[error("request context failed: {0}")]
    Context(#[from] ContextError),
    #[error("the forge is not supported by this service")]
    UnsupportedForge,
    #[error("the change was not found")]
    NotFound,
    #[error("the forge requires authentication")]
    AuthenticationRequired,
    #[error("the forge refused the read: {reason}")]
    Forbidden { reason: String },
    #[error("the forge rate limit is spent")]
    RateLimited {
        #[serde(rename = "resetAt", default, skip_serializing_if = "Option::is_none")]
        reset_at: Option<String>,
    },
    #[error("the forge answered an error ({status}): {message}")]
    Upstream { status: u16, message: String },
    #[error("the forge is unreachable")]
    Unavailable,
    #[error("the forge rejected the page cursor")]
    InvalidCursor,
    /// The change's head differed between reads. No pages are returned; read again from `head`.
    #[error("the change moved to {head}")]
    Moved { head: String },
}

clay_mdk::method_core::methods! {
    error = ForgeReadError, nsid_prefix = "org.example.forges.";
    ListPullRequests => SummaryPage, procedure, "listPullRequests";
    GetPullRequest => PullRequestChange, procedure, "getPullRequest";
}

/// The published Lexicons (`src/forges_nodule/src/lexicons.ts`), as intxt decodes them: which
/// fields an answer always carries and which the forge may leave out. A field the Lexicon calls
/// optional decodes as absent; a field it calls required is a decode failure, so a service that
/// stops sending one is heard rather than silently read as empty.
#[cfg(test)]
mod contract {
    use super::*;
    use serde_json::Value;
    use serde_json::json;

    fn repo() -> Value {
        json!({
            "forge": "github",
            "instance": "github.com",
            "path": "dman-os/townframe",
            "id": "943015181",
        })
    }

    /// A summary with exactly the fields the Lexicon requires.
    fn summary() -> Value {
        json!({
            "repo": repo(),
            "number": 563,
            "title": "Review the authority actors",
            "state": "open",
            "draft": false,
            "head": { "ref": "intxt", "sha": "36a97982cc47861bfdc8b4249edf1fcff059a246" },
            "base": { "ref": "main", "sha": "2de3b1b1cb30ad905e19e6c4c870d4e7defe9aa6" },
        })
    }

    /// `base` with every field of `fields` written over it.
    fn with(mut base: Value, fields: Value) -> Value {
        let object = base.as_object_mut().expect("a JSON object");
        for (field, value) in fields.as_object().expect("a JSON object") {
            object.insert(field.clone(), value.clone());
        }
        base
    }

    fn without(mut value: Value, field: &str) -> Value {
        value
            .as_object_mut()
            .expect("a JSON object")
            .remove(field)
            .unwrap_or_else(|| panic!("{field} is a field of this object"));
        value
    }

    #[test]
    fn a_summary_decodes_with_and_without_the_metadata_the_lexicon_leaves_optional() {
        let bare: PullRequestSummary = serde_json::from_value(summary()).unwrap();
        assert_eq!(bare.number, 563);
        assert_eq!(bare.author, None);
        assert_eq!(bare.url, None);
        assert_eq!(bare.created_at, None);
        assert_eq!(bare.updated_at, None);

        let full: PullRequestSummary = serde_json::from_value(with(
            summary(),
            json!({
                "author": "someone",
                "url": "https://github.com/dman-os/townframe/pull/563",
                "createdAt": "2026-12-15T10:00:00Z",
                "updatedAt": "2026-12-15T11:00:00Z",
            }),
        ))
        .unwrap();
        assert_eq!(full.author.as_deref(), Some("someone"));
        assert_eq!(full.updated_at.as_deref(), Some("2026-12-15T11:00:00Z"));
    }

    #[test]
    fn a_summary_needs_every_field_the_lexicon_requires() {
        for field in [
            "repo", "number", "title", "state", "draft", "head", "base",
        ] {
            let missing = without(summary(), field);
            assert!(
                serde_json::from_value::<PullRequestSummary>(missing).is_err(),
                "a summary without {field} is not a summary"
            );
        }
        let mut unknown_state = summary();
        unknown_state["state"] = json!("reopened");
        assert!(serde_json::from_value::<PullRequestSummary>(unknown_state).is_err());
    }

    /// A pull request with exactly the fields the Lexicon requires.
    fn pull_request() -> Value {
        with(summary(), json!({ "warnings": [] }))
    }

    #[test]
    fn a_pull_request_decodes_with_only_what_the_lexicon_requires() {
        let bare: PullRequest = serde_json::from_value(pull_request()).unwrap();
        assert_eq!(bare.body, None);
        assert_eq!(bare.stats, None);
        assert_eq!(bare.checks, None);

        let full: PullRequest = serde_json::from_value(with(
            pull_request(),
            json!({
                "author": "someone",
                "url": "https://github.com/dman-os/townframe/pull/563",
                "createdAt": "2026-12-15T10:00:00Z",
                "updatedAt": "2026-12-15T11:00:00Z",
                "body": "The body",
                "closedAt": "2026-12-15T12:00:00Z",
                "mergedAt": "2026-12-15T12:00:00Z",
                "stats": { "additions": 2, "deletions": 0, "changedFiles": 1, "commits": 1 },
                "checks": { "state": "success", "total": 3, "failed": 0, "url": "https://checks" },
                "warnings": ["the forge omitted one patch"],
            }),
        ))
        .unwrap();
        assert_eq!(full.body.as_deref(), Some("The body"));
        assert_eq!(full.warnings, ["the forge omitted one patch"]);
        assert_eq!(full.stats.as_ref().unwrap().additions, Some(2));
        assert_eq!(full.checks.as_ref().unwrap().state, ChecksState::Success);
    }

    #[test]
    fn a_pull_request_needs_its_warnings() {
        assert!(serde_json::from_value::<PullRequest>(without(pull_request(), "warnings")).is_err());
    }

    #[test]
    fn stats_and_checks_carry_only_what_the_lexicon_names() {
        let empty: ChangeStats = serde_json::from_value(json!({})).unwrap();
        assert_eq!(empty, ChangeStats::default());
        let checks: Checks = serde_json::from_value(json!({ "state": "pending" })).unwrap();
        assert_eq!(checks.total, None);
        assert!(
            serde_json::from_value::<Checks>(json!({ "state": "flaky" })).is_err(),
            "the Lexicon names four check states"
        );
    }

    #[test]
    fn a_commit_needs_its_parents_and_may_have_no_author() {
        let bare: Commit = serde_json::from_value(json!({
            "sha": "1ab8882007201cbcb5e282e58af80bb01918e93c",
            "message": "Add the actors",
            "parents": ["2de3b1b1cb30ad905e19e6c4c870d4e7defe9aa6"],
        }))
        .unwrap();
        assert_eq!(bare.author, None);
        assert_eq!(bare.url, None);
        assert!(
            serde_json::from_value::<Commit>(json!({
                "sha": "1ab8882007201cbcb5e282e58af80bb01918e93c",
                "message": "Add the actors",
            }))
            .is_err()
        );
        let authored: Commit = serde_json::from_value(json!({
            "sha": "1ab8882007201cbcb5e282e58af80bb01918e93c",
            "message": "Add the actors",
            "parents": [],
            "author": { "name": "Someone", "login": "someone", "date": "2026-12-15T10:00:00Z" },
            "url": "https://github.com/dman-os/townframe/commit/1ab8882",
        }))
        .unwrap();
        assert_eq!(authored.author.unwrap().login.as_deref(), Some("someone"));
    }

    #[test]
    fn a_file_change_needs_its_path_status_and_patch_state() {
        let bare: FileChange = serde_json::from_value(json!({
            "path": "docs/adrs/022-authority-actors-capabilities-and-grants.md",
            "status": "modified",
            "patchState": "omitted",
        }))
        .unwrap();
        assert_eq!(bare.patch, None);
        assert_eq!(bare.previous_path, None);
        for field in ["path", "status", "patchState"] {
            let missing = without(
                json!({
                    "path": "docs/adrs/022.md",
                    "status": "modified",
                    "patchState": "inline",
                }),
                field,
            );
            assert!(
                serde_json::from_value::<FileChange>(missing).is_err(),
                "a file change without {field} is not a file change"
            );
        }
        assert!(
            serde_json::from_value::<FileChange>(json!({
                "path": "docs/adrs/022.md",
                "status": "touched",
                "patchState": "inline",
            }))
            .is_err()
        );
    }

    #[test]
    fn the_pages_decode_without_a_cursor() {
        let summary: SummaryPage = serde_json::from_value(json!({ "items": [summary()] })).unwrap();
        assert_eq!(summary.items.len(), 1);
        assert_eq!(summary.cursor, None);
        let commits: CommitPage = serde_json::from_value(json!({ "items": [] })).unwrap();
        assert_eq!(commits.cursor, None);
        let files: FilePage = serde_json::from_value(json!({ "items": [] })).unwrap();
        assert_eq!(files.cursor, None);
    }

    #[test]
    fn a_list_request_sends_only_what_it_asks_for() {
        let locator = RepoLocator::github("dman-os/townframe");
        let bare = serde_json::to_value(ListPullRequests {
            repo: locator.clone(),
            state: None,
            page: None,
        })
        .unwrap();
        assert_eq!(bare, json!({ "repo": locator }));

        let asked = serde_json::to_value(ListPullRequests {
            repo: locator.clone(),
            state: Some(ListState::Open),
            page: Some(PageRequest::first(30)),
        })
        .unwrap();
        assert_eq!(
            asked,
            json!({ "repo": locator, "state": "open", "page": { "perPage": 30 } })
        );
    }

    #[test]
    fn a_get_request_names_both_pages_and_omits_an_unpinned_head() {
        let locator = RepoLocator::github("dman-os/townframe");
        let request = serde_json::to_value(GetPullRequest {
            repo: locator.clone(),
            number: 563,
            head: None,
            commits: PageRequest::first(30),
            files: PageRequest::first(30),
        })
        .unwrap();
        assert_eq!(
            request,
            json!({
                "repo": locator,
                "number": 563,
                "commits": { "perPage": 30 },
                "files": { "perPage": 30 },
            })
        );
    }

    #[test]
    fn every_service_error_decodes_as_the_service_writes_it() {
        let decode = |value: serde_json::Value| serde_json::from_value::<ForgeReadError>(value);
        assert_eq!(decode(json!("NotFound")).unwrap(), ForgeReadError::NotFound);
        assert_eq!(
            decode(json!("Unavailable")).unwrap(),
            ForgeReadError::Unavailable
        );
        assert_eq!(
            decode(json!({ "Forbidden": { "reason": "no" } })).unwrap(),
            ForgeReadError::Forbidden {
                reason: "no".into()
            }
        );
        assert_eq!(
            decode(json!({ "RateLimited": { "resetAt": "2026-12-15T12:00:00Z" } })).unwrap(),
            ForgeReadError::RateLimited {
                reset_at: Some("2026-12-15T12:00:00Z".into())
            }
        );
        assert_eq!(
            decode(json!({ "RateLimited": {} })).unwrap(),
            ForgeReadError::RateLimited { reset_at: None }
        );
        assert_eq!(
            decode(json!({ "Upstream": { "status": 502, "message": "bad gateway" } })).unwrap(),
            ForgeReadError::Upstream {
                status: 502,
                message: "bad gateway".into()
            }
        );
        assert_eq!(
            decode(json!({ "Moved": { "head": "36a9798" } })).unwrap(),
            ForgeReadError::Moved {
                head: "36a9798".into()
            }
        );
        // A missing grant travels as the context error the node refuses with, whoever lacks it.
        assert_eq!(
            decode(json!({
                "Context": {
                    "MissingAuthority": {
                        "cartridge": "did:web:device.dayframe.example/forges",
                        "permbind": "github",
                        "request": null,
                    }
                }
            }))
            .unwrap(),
            ForgeReadError::Context(ContextError::MissingAuthority {
                cartridge: "did:web:device.dayframe.example/forges".into(),
                permbind: "github".into(),
                request: None,
            })
        );
    }
}
