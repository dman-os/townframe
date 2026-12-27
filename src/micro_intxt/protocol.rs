//! The forge service's typed read contract, as intxt calls it over `dispatch.local`: the two
//! procedures `org.example.forges.listPullRequests` and `getPullRequest`, their wire types
//! (matching the Lexicons the service publishes), and the errors they answer. Intxt holds no
//! network access; these calls reach the forge service on the node, which owns `#net`.
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumListing;
use big_cabinet_core::doc::DatumsRead;
use big_cabinet_core::doc::DocsError;
use clay_mdk::method_core::ContextError;
use clay_mdk::method_core::Method;
use clay_mdk::method_core::XrpcMethod;
use serde::Deserialize;
use serde::Serialize;

/// The Cabinet reads the session reader sends as a guest. A guest holds no capability: its host
/// binds the micro's live handle to each call, and its egress refuses a request that names one.
/// These are the node's request types without the `capability` field, answering and failing as
/// the originals do; `ListDrawers` has an optional capability and is sent as itself with `None`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReadDatums {
    pub(crate) doc_id: DocId,
    pub(crate) at: At,
    pub(crate) datums: BTreeSet<DatumKey>,
}

impl Method for ReadDatums {
    type Output = DatumsRead;
    type Error = DocsError;
    const XRPC: XrpcMethod = <big_cabinet_core::doc::ReadDatums as Method>::XRPC;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListDatums {
    pub(crate) doc_id: DocId,
    pub(crate) at: At,
}

impl Method for ListDatums {
    type Output = DatumListing;
    type Error = DocsError;
    const XRPC: XrpcMethod = <big_cabinet_core::doc::ListDatums as Method>::XRPC;
}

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
mod contract;
