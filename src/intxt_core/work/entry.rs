use big_cabinet_core::DatumPin;
use big_cabinet_core::DatumReference;
use big_cabinet_core::datum::Extra;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

/// An intxt includes a repository (`repoEntry/<repo uuid>`, in the intxt's index document).
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RepoEntry {
    pub repo: DatumReference,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Marks a content document of an intxt's drawer as one writer's commits
/// (`org.example.intxt.commits/main`): where that writer's `add`s put `gitCommit/<sha>` for every
/// commit they reference, the `rewrite`/`rewrittenFrom` links between them, and the pack and diff
/// blob datums their entries name. A writer is an attested actor, which today is a node's
/// operator. Commits are content-addressed, so the same commit written by two writers is the same
/// datum in two documents and readers take either. Readers find every writer's commits by this tag
/// across the drawer's documents; no slot names "the" commits document, so two nodes' first `add`s
/// cannot race for one. `new --with` lends a related intxt's commits documents to the new drawer.
#[macros::datum(authority = "org.example.intxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Commits {
    /// The actor that created the document, as its uuid text.
    pub writer: String,
    #[serde(flatten)]
    pub extra: Extra,
}

/// An intxt includes a worktree's capture (`worktreeEntry/<worktree uuid>`).
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeEntry {
    pub worktree: DatumReference,
    #[serde(flatten)]
    pub extra: Extra,
}

/// An intxt includes a GitHub pull request (`githubPullEntry/<owner>/<repo>/<number>`): the
/// reference is the `githubPull` datum in the pull request's own document, which the intxt's
/// drawer shares so everyone the intxt is shared with reads it.
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GithubPullEntry {
    pub pull: DatumReference,
    #[serde(flatten)]
    pub extra: Extra,
}

/// An intxt includes an agent session (`sessionEntry/<session id>`).
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionEntry {
    pub session: DatumReference,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A Git range at an addressable Body occurrence. Without a pack, the reader needs independent
/// Git access to the named repository. An occurrence's key does not change if its tip moves.
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitCommitEntry {
    /// Public repository label chosen by the author. Older entries may have only a pack.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    /// The Git object ID of the range tip.
    pub tip: String,
    /// The commit key of the commit the recipient is assumed to hold: the merge base of the
    /// range. None when the range reaches the root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    /// Absent for an external Git range. When present, this names a separate pack datum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pack: Option<DatumReference>,
    /// The `org.example.daybook.blob` datum (`text/x-diff`) in the adding writer's commits
    /// document holding `git diff -M <base>..<tip>` (the empty tree when there is no base), so a
    /// reader can show the diff without parsing a git pack. Derived from the pack's commits and
    /// absent when the diff was too large to carry (ADR work-capture-datums §4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<DatumReference>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// An authored result about an exact accepted version of a Git range. The Body points to this
/// result independently; changing the live range does not update its citation.
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitCommitResult {
    pub text: String,
    pub revision: DatumPin,
    #[serde(flatten)]
    pub extra: Extra,
}

/// An intxt names a jj change (`jjChangeEntry/<change id>`) and follows it through its rewrites:
/// every commit the change has had is in the intxt, the latest is its current form. The pack
/// holds every commit of the change's evolution.
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JjChangeEntry {
    /// The pack's `org.example.daybook.blob` datum in the adding writer's commits document,
    /// as [`GitCommitEntry::pack`].
    pub pack: DatumReference,
    /// As [`GitCommitEntry::patch`], the diff of the change's current commit against its parent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<DatumReference>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// An intxt tracks a ref as one clone saw it (`gitRefEntry/<clone uuid>/<ref name>`, keyed like
/// the `gitRef` it follows). Tracking the same name on a second machine is a second entry:
/// clones are never merged (ADR work-capture-datums §8).
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GitRefEntry {
    /// The clone's `gitRef` datum.
    #[serde(rename = "ref")]
    pub reference: DatumReference,
    /// The commit key of what a review of the ref compares against; as `GitCommitEntry::base`,
    /// a plain string that intxt resolves itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    #[serde(flatten)]
    pub extra: Extra,
}
