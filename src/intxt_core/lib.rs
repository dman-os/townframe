//! Native intxt vocabulary and reader. A root is a drawer, not its descriptor or its index.
//!
//! - [`generic`]: what makes a document an intxt's index (the marker, the title and the body).
//! - [`work`]: captured work (repositories, worktrees and their op logs, git and jj objects, agent
//!   sessions) and the entry datums an intxt uses to include it.
//! - [`capture`]: what one capture hook observed, as the recorder takes it. These are not datums a
//!   node stores.
//! - [`client`]: reading an index back through Cabinet.
//!
//! References between datums are `dtxt:` URLs. A field naming a whole datum is a
//! [`big_cabinet_core::DatumReference`]; a field naming a position inside one (an op's cause) is a
//! [`big_cabinet_core::Location`].

use std::sync::LazyLock;

use big_cabinet_core::datum::Declaration;
use big_cabinet_core::datum::Universe;

pub mod capture;
pub mod cartridge;
pub mod client;
pub mod generic;
pub mod work;

/// Every datum intxt stores, in the order a node is given them.
pub static UNIVERSE: LazyLock<Universe> = LazyLock::new(|| {
    Universe::collect([
        Declaration::of::<generic::Intxt>().unwrap(),
        Declaration::of::<generic::Title>().unwrap(),
        Declaration::of::<generic::Body>().unwrap(),
        Declaration::of::<work::GitRepo>().unwrap(),
        Declaration::of::<work::GitClone>().unwrap(),
        Declaration::of::<work::Worktree>().unwrap(),
        Declaration::of::<work::WorktreeOp>().unwrap(),
        Declaration::of::<work::File>().unwrap(),
        Declaration::of::<work::GitCommit>().unwrap(),
        Declaration::of::<work::Rewrite>().unwrap(),
        Declaration::of::<work::RewrittenFrom>().unwrap(),
        Declaration::of::<work::GithubPull>().unwrap(),
        Declaration::of::<work::GitRef>().unwrap(),
        Declaration::of::<work::JjOperation>().unwrap(),
        Declaration::of::<work::JjChange>().unwrap(),
        Declaration::of::<work::AgentSession>().unwrap(),
        Declaration::of::<work::PromptTurn>().unwrap(),
        Declaration::of::<work::Plan>().unwrap(),
        Declaration::of::<work::RepoEntry>().unwrap(),
        Declaration::of::<work::Commits>().unwrap(),
        Declaration::of::<work::WorktreeEntry>().unwrap(),
        Declaration::of::<work::SessionEntry>().unwrap(),
        Declaration::of::<work::GithubPullEntry>().unwrap(),
        Declaration::of::<work::GitCommitEntry>().unwrap(),
        Declaration::of::<work::GitCommitResult>().unwrap(),
        Declaration::of::<work::JjChangeEntry>().unwrap(),
        Declaration::of::<work::GitRefEntry>().unwrap(),
    ])
});

#[cfg(test)]
mod contract;
#[cfg(test)]
mod tests;
