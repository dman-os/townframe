use super::*;
use intxt_capture::git::Git;
use intxt_capture::host;
use intxt_core::work::OpKind;
use intxt_nodule::Selection;
use std::path::Path;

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
}

impl Associate {
    pub(super) async fn run(self, native: &Native<NodeXrpc>) -> Res<()> {
        let node_dir = lazy::config().await?.node_dir.clone();
        let capture = capture::remembered_drawer(node_dir.root())?
            .ok_or_else(|| eyre::eyre!("no private capture on this node"))?;
        let (worktree, op) = native.select_op(capture, &self.selector).await?;
        let git_op = match op.kind {
            OpKind::Commit
            | OpKind::Amend
            | OpKind::Rebase
            | OpKind::Merge
            | OpKind::CherryPick
            | OpKind::Revert => op.git,
            _ => None,
        };
        let tip = git_op.and_then(|git| git.to).ok_or_else(|| {
            eyre::eyre!("{} is not an observed Git commit or rewrite", self.selector)
        })?;
        let normal = op.kind == OpKind::Commit;
        let (base, tip) = tokio::task::spawn_blocking(move || {
            let local = host::enabled(Path::new(&worktree.path))?
                .filter(|held| {
                    held.identity().worktree_id == worktree.id
                        && held.identity().clone_id.as_bytes() == worktree.clone.key().slot_bytes()
                })
                .ok_or_else(|| {
                    eyre::eyre!("the recorded checkout is missing, replaced or disabled")
                })?;
            Ok::<_, eyre::Report>(
                Git::new(local.root())
                    .range_base(&tip, self.base.as_deref(), normal)
                    .map(|base| (base, tip))?,
            )
        })
        .await??;
        let (root, _, _) = find(native, &self.intxt).await?;
        let selection = Selection::external(self.repo, base, tip, self.result)?;
        let command = CommandId::try_from(format!("day-intxt-associate-{}", Uuid7::new()))
            .expect("a short ASCII label is a command id");
        let entry = native.associate(&root, selection, command).await?;
        writeln!(out(), "{entry}")?;
        Ok(())
    }
}
