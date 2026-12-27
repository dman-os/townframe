use std::path::Path;

use intxt_capture::git::Git;
use intxt_capture::host::follow::Lease;
use intxt_core::work::GitCommitEntry;
use intxt_core::work::OpKind;
use intxt_nodule::Selection;

use super::*;

#[derive(Debug, clap::Args)]
pub(crate) struct Associate {
    /// The intxt's id, or a prefix that names one intxt
    intxt: String,
    /// The exact worktree-id:sequence from `day intxt capture recent`
    selector: String,
    /// A repository label you intend to share; no remote URL is inferred
    #[arg(long)]
    repo: String,
    /// Full ancestor commit ID; defaults to the parent of a normal one-parent commit
    #[arg(long)]
    base: Option<String>,
    /// Your result text about this exact revision, also shared
    #[arg(long)]
    result: Option<String>,
    /// Share all future direct commits on this full refs/heads/<name> in the selected worktree
    #[arg(long, value_name = "REF")]
    follow: Option<String>,
}

impl Associate {
    pub(super) async fn run(self, native: &Native<NodeXrpc>) -> Res<()> {
        let node_dir = lazy::config().await?.node_dir.clone();
        let capture = capture::remembered_drawer(node_dir.root())?
            .ok_or_else(|| eyre::eyre!("no private capture on this node"))?;
        let (worktree, op) = native.select_op(capture, &self.selector).await?;
        let seq: u64 = self.selector.split_once(':').unwrap().1.parse().unwrap();
        let git_op = match op.kind {
            OpKind::Commit
            | OpKind::Amend
            | OpKind::Rebase
            | OpKind::Merge
            | OpKind::CherryPick
            | OpKind::Revert => op.git.as_ref(),
            _ => None,
        };
        let tip = git_op.and_then(|git| git.to.clone()).ok_or_else(|| {
            eyre::eyre!("{} is not an observed Git commit or rewrite", self.selector)
        })?;
        let (root, _, _) = find(native, &self.intxt).await?;
        let mut bindings = match self.follow {
            Some(_) => Some(follow::Bindings::open(node_dir.root()).await?),
            None => None,
        };
        let reference = self.follow;
        let (lease, base, tip, start) = tokio::task::spawn_blocking(move || {
            let lease = Lease::open(Path::new(&worktree.path))?
                .filter(|lease| {
                    lease.identity().worktree_id == worktree.id
                        && lease.identity().clone_id.as_bytes() == worktree.clone.key().slot_bytes()
                })
                .ok_or_else(|| {
                    eyre::eyre!("the recorded checkout is missing, replaced or disabled")
                })?;
            let git = Git::new(&lease.identity().root);
            let base = git.range_base(&tip, self.base.as_deref(), op.kind == OpKind::Commit)?;
            let start = if let Some(reference) = reference {
                eyre::ensure!(op.git.as_ref().and_then(|git| git.reference.as_deref()) == Some(&reference),
                    "the selected operation is not on the named branch; give its full refs/heads/<name>");
                let generation = lease.generation_at(seq).ok_or_else(|| {
                    eyre::eyre!("select a commit recorded within the current capture interval; for older installations run capture enable again first")
                })?;
                let branch = lease.branch(&reference)?.ok_or_else(|| eyre::eyre!("observe the current branch before selecting it for follow"))?;
                Some((reference, generation, branch.start(&op)?))
            } else {
                None
            };
            Ok::<_, eyre::Report>((lease, base, tip, start))
        }).await??;
        let start = if let Some((reference, generation, cursor)) = start {
            // The branch tip alone is not proof that the chosen slot is its current captured
            // move: later recorded resets may have returned to exactly that tip.
            let (doc, end) = lease
                .recorded()
                .expect("a selected operation has a worktree doc");
            let doc = doc
                .parse()
                .expect("recording saves the worktree document id");
            eyre::ensure!(
                seq < end,
                "the selected op is not at a committed local checkpoint"
            );
            let mut pos = seq + 1;
            while pos < end {
                let through = pos.saturating_add(256).min(end);
                let ops = native
                    .read_ops(capture, &doc, &lease.identity().worktree_id, pos..through)
                    .await?;
                eyre::ensure!(
                    !ops.iter().any(|op| follow::moves_ref(op, &reference)),
                    "the named branch moved after the selected commit; select its current recorded commit"
                );
                pos = through;
            }
            Some(follow::Start {
                reference,
                generation,
                cursor,
                next_seq: end,
            })
        } else {
            None
        };
        let selection =
            Selection::external(self.repo.clone(), base.clone(), tip.clone(), self.result)?;
        let command = CommandId::try_from(format!("day-intxt-associate-{}", Uuid7::new()))
            .expect("a short ASCII label is a command id");
        let association = native.associate(&root, selection, command).await?;
        writeln!(out(), "{}", association.entry)?;
        if let Some(start) = start {
            let range = GitCommitEntry {
                repository: Some(self.repo),
                base: Some(base),
                tip,
                pack: None,
                patch: None,
                extra: Default::default(),
            };
            let scope = format!(
                "following all future direct commits on {} in the selected worktree, regardless of subject",
                start.reference
            );
            bindings
                .as_mut()
                .expect("follow holds the binding lock")
                .add(follow::Binding::new(
                    root.drawer.drawer,
                    association,
                    &lease,
                    start,
                    range,
                ))
                .wrap_err("published the fixed entry above, but did not start following")?;
            eprintln!("{scope}");
        }
        Ok(())
    }
}
