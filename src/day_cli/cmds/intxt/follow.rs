//! Private per-destination continuation. Capture commits first; failure to publish never rolls
//! private capture back. A restarted publisher replays only the unacknowledged recorded slots.

use std::fs::File;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::path::PathBuf;

use intxt_capture::host::follow::BranchCursor;
use intxt_capture::host::follow::Lease;
use intxt_core::client::IntxtError;
use intxt_core::work::GitCommitEntry;
use intxt_core::work::OpKind;
use intxt_nodule::Association;
use serde::Deserialize;
use serde::Serialize;
use service_utils_rs::ClientError;

use super::*;

#[derive(Serialize, Deserialize)]
pub(super) struct Binding {
    pub destination: DrawerId,
    entry: big_cabinet_core::DatumReference,
    source: DrawerId,
    pub checkout: PathBuf,
    pub worktree: String,
    pub reference: String,
    pub generation: Uuid7,
    pub cursor: BranchCursor,
    pub next_seq: u64,
    pub range: GitCommitEntry,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    paused: Option<String>,
}

pub(super) struct Bindings {
    path: PathBuf,
    rows: Vec<Binding>,
    _lock: File,
}

impl Bindings {
    pub async fn open(node_dir: &Path) -> Res<Self> {
        let dir = node_dir.join("intxt");
        tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&dir)?;
            let lock = File::options()
                .create(true)
                .append(true)
                .open(dir.join("follow.lock"))?;
            lock.lock()?;
            let path = dir.join("follow.json");
            let rows = match std::fs::read(&path) {
                Ok(bytes) => {
                    serde_json::from_slice(&bytes).wrap_err("parsing private follow bindings")?
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(error) => return Err(error.into()),
            };
            Ok(Self {
                path,
                rows,
                _lock: lock,
            })
        })
        .await?
    }

    pub fn add(&mut self, binding: Binding) -> Res<()> {
        self.rows.push(binding);
        self.save()
    }

    fn save(&self) -> Res<()> {
        self.persist().wrap_err("saving private follow bindings")
    }

    fn persist(&self) -> Res<()> {
        let temporary = self.path.with_extension("tmp");
        let mut file = File::options()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(&serde_json::to_vec(&self.rows)?)?;
        file.sync_all()?;
        std::fs::rename(temporary, &self.path)?;
        File::open(self.path.parent().expect("the registry has a parent"))?.sync_all()?;
        Ok(())
    }
}

pub(super) async fn unfollow(native: &Native<NodeXrpc>, intxt: &str, entry: &str) -> Res<()> {
    let (root, _, _) = find(native, intxt).await?;
    let mut bindings = Bindings::open(lazy::config().await?.node_dir.root()).await?;
    let entry = big_cabinet_core::DatumReference::parse(entry)?;
    let previous = bindings.rows.len();
    bindings
        .rows
        .retain(|row| row.destination != root.drawer.drawer || row.entry != entry);
    eyre::ensure!(
        bindings.rows.len() != previous,
        "this node has no follow binding for that entry in this intxt"
    );
    bindings.save()?;
    writeln!(
        out(),
        "future updates stopped; previously shared revisions were not withdrawn"
    )?;
    Ok(())
}

pub(super) async fn after_record(
    native: &Native<NodeXrpc>,
    node_dir: &Path,
    capture: DrawerId,
    roots: Vec<PathBuf>,
) -> Res<()> {
    if roots.is_empty() || !node_dir.join("intxt/follow.json").try_exists()? {
        return Ok(());
    }
    // Release the recorder's leases before acquiring the binding lock. Association and replay
    // both acquire binding lock -> worktree lease, so unfollow also fences in-flight writes.
    let mut bindings = Bindings::open(node_dir).await?;
    for root in roots {
        if !bindings
            .rows
            .iter()
            .any(|row| row.checkout == root && row.paused.is_none())
        {
            continue;
        }
        let (root, lease) =
            tokio::task::spawn_blocking(move || Lease::open(&root).map(|lease| (root, lease)))
                .await??;
        for i in 0..bindings.rows.len() {
            let row = &bindings.rows[i];
            if row.checkout != root || row.paused.is_some() {
                continue;
            }
            if let Err(failure) = replay(native, capture, lease.as_ref(), &mut bindings, i).await {
                let row = &mut bindings.rows[i];
                match failure {
                    Failure::Stop(error) => {
                        let reason = format!("{error:#}");
                        eprintln!(
                            "intxt follow {} paused; select again: {}",
                            row.entry,
                            reason.escape_debug()
                        );
                        row.paused = Some(reason);
                        bindings.save()?;
                    }
                    Failure::Retry(error) => {
                        eprintln!("intxt follow {} has not checkpointed: {error:#}", row.entry)
                    }
                }
            }
        }
    }
    Ok(())
}

pub(super) struct Start {
    pub reference: String,
    pub generation: Uuid7,
    pub cursor: BranchCursor,
    pub next_seq: u64,
}

impl Binding {
    pub fn new(
        destination: DrawerId,
        association: Association,
        lease: &Lease,
        start: Start,
        range: GitCommitEntry,
    ) -> Self {
        Self {
            destination,
            entry: association.entry,
            source: association.source,
            checkout: lease.identity().root.clone(),
            worktree: lease.identity().worktree_id.clone(),
            reference: start.reference,
            generation: start.generation,
            cursor: start.cursor,
            next_seq: start.next_seq,
            range,
            paused: None,
        }
    }
}

enum Failure {
    Stop(eyre::Report),
    Retry(eyre::Report),
}

impl Failure {
    fn stop(error: impl Into<eyre::Report>) -> Self {
        Self::Stop(error.into())
    }
    fn retry(error: impl Into<eyre::Report>) -> Self {
        Self::Retry(error.into())
    }

    fn node(error: intxt_nodule::Error) -> Self {
        use intxt_nodule::Error;
        match &error {
            Error::Docs(ClientError::Transport { .. })
            | Error::Drawers(ClientError::Transport { .. })
            | Error::Intxt(IntxtError::Cabinet(ClientError::Transport { .. })) => {
                Self::retry(error)
            }
            _ => Self::stop(error),
        }
    }
}

pub(super) fn moves_ref(op: &intxt_core::work::WorktreeOp, reference: &str) -> bool {
    op.kind != OpKind::Checkout
        && op
            .git
            .as_ref()
            .is_some_and(|git| git.reference.as_deref() == Some(reference))
}

async fn replay(
    native: &Native<NodeXrpc>,
    capture: DrawerId,
    lease: Option<&Lease>,
    bindings: &mut Bindings,
    i: usize,
) -> Result<(), Failure> {
    let row = &bindings.rows[i];
    let lease = lease
        .filter(|lease| {
            lease.identity().worktree_id == row.worktree
                && lease.generation_at(row.next_seq) == Some(row.generation)
        })
        .ok_or_else(|| {
            Failure::stop(eyre::eyre!("capture consent or reflog continuity changed"))
        })?;
    let Some(branch) = lease.branch(&row.reference).map_err(Failure::stop)? else {
        return Ok(());
    };
    let mut updates = branch.updates(&row.cursor).map_err(Failure::stop)?;
    let (doc, end) = lease
        .recorded()
        .expect("a followed worktree had a recorded operation");
    let doc = doc
        .parse()
        .expect("recording saves the worktree document id");
    let association = Association {
        entry: row.entry.clone(),
        source: row.source,
    };
    let mut next_seq = row.next_seq;
    while next_seq < end {
        let through = next_seq.saturating_add(256).min(end);
        let ops = native
            .read_ops(capture, &doc, &bindings.rows[i].worktree, next_seq..through)
            .await
            .map_err(Failure::node)?;
        for op in ops {
            next_seq += 1;
            let row = &bindings.rows[i];
            if !moves_ref(&op, &row.reference) {
                continue;
            }
            let update = updates.next().ok_or_else(|| {
                Failure::stop(eyre::eyre!(
                    "the recorded move has no matching branch event"
                ))
            })?;
            let (tip, cursor) = update
                .successor(lease, &op, &row.range.tip)
                .map_err(Failure::stop)?;
            let key = format!("{}/{}", row.entry, next_seq - 1);
            let command = CommandId::try_from(format!(
                "day-intxt-follow-{}",
                blake3::hash(key.as_bytes()).to_hex()
            ))
            .expect("a short digest is a command id");
            native
                .advance_association(row.destination, &association, &row.range, &tip, command)
                .await
                .map_err(Failure::node)?;
            let row = &mut bindings.rows[i];
            row.range.tip = tip;
            row.cursor = cursor;
            row.next_seq = next_seq;
            bindings.save().map_err(Failure::retry)?;
        }
    }
    if updates.next().is_some() {
        return Err(Failure::stop(eyre::eyre!(
            "the named branch moved outside this worktree's recorded direct commits"
        )));
    }
    if bindings.rows[i].next_seq != next_seq {
        bindings.rows[i].next_seq = next_seq;
        bindings.save().map_err(Failure::retry)?;
    }
    Ok(())
}
