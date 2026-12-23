//! Local continuity evidence, never part of the projected Git range. The private operation log
//! says what this worktree observed; the branch reflog independently accounts for every move of
//! the named ref, including moves while this worktree was on another branch.

use super::*;
use crate::git::parse_reflog_entry;
use big_cabinet_core::dmeta::Uuid7;
use intxt_core::work::WorktreeOp;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct Continuity {
    pub(super) generation: Option<Uuid7>,
    since: u64,
}

impl Continuity {
    pub(super) fn starting_at(since: u64) -> Self {
        Self {
            generation: Some(Uuid7::new()),
            since,
        }
    }
}

/// A consistent view of the committed capture cursor. Holding it prevents disable, re-enable
/// and recorder commits until the caller finishes with the evidence. It does not lock out Git.
pub struct Lease {
    identity: Identity,
    state: WorktreeHost,
    _lock: File,
}

impl Lease {
    pub fn open(root: &Path) -> Result<Option<Self>, Error> {
        let Some(worktree) = enabled(root)? else {
            return Ok(None);
        };
        let identity = worktree.0;
        let lock = lock(&identity.git_dir.join("intxt/lock"))?;
        if !Enabled::marker(&identity.git_dir).try_exists()? {
            return Ok(None);
        }
        let state = load(&identity.git_dir.join("intxt/state.json"))?;
        Ok(Some(Self {
            identity,
            state,
            _lock: lock,
        }))
    }

    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    /// A sequence from before this generation is not evidence of current consent or continuity.
    pub fn generation_at(&self, seq: u64) -> Option<Uuid7> {
        (self.state.continuity.since <= seq && seq <= self.state.next_seq)
            .then_some(self.state.continuity.generation)
            .flatten()
    }

    pub fn recorded(&self) -> Option<(&str, u64)> {
        Some((self.state.docs.worktree.as_deref()?, self.state.next_seq))
    }

    /// None means Git has moved since the recorder's latest committed look. Wait for the next
    /// observation; do not replace the captured cursor with a live tip.
    pub fn branch(&self, reference: &str) -> Result<Option<Branch>, Error> {
        let git = Git::new(&self.identity.root);
        if !reference.starts_with("refs/heads/")
            || git.run(&["check-ref-format", reference]).is_err()
        {
            return Err(Error::Format(
                "follow requires a full refs/heads/<name>".into(),
            ));
        }
        let Some(tip) = self
            .state
            .observed
            .git()
            .follow_tip(&self.identity, reference)?
        else {
            return Ok(None);
        };
        let data = std::fs::read(self.identity.common_dir.join("logs").join(reference))?;
        let log = Branch { tip, data };
        // A branch without a complete reflog cannot prove continuity.
        let last = log.last()?;
        if last.new != log.tip {
            return Ok(None);
        }
        Ok(Some(log))
    }
}

/// An opaque prefix of the branch's reflog; even a reset back to the old tip does not erase the
/// next move. Rewritten or expired prefixes fail closed rather than searching for a matching OID.
#[derive(Clone, Serialize, Deserialize)]
pub struct BranchCursor {
    offset: usize,
    digest: [u8; 32],
}

pub struct Branch {
    tip: String,
    data: Vec<u8>,
}

use crate::git::ReflogEntry;

impl Branch {
    fn last(&self) -> Result<ReflogEntry, Error> {
        let data = self
            .data
            .strip_suffix(b"\n")
            .filter(|data| !data.is_empty())
            .ok_or_else(|| Error::Format("no complete branch reflog".into()))?;
        let last = data
            .rsplit(|byte| *byte == b'\n')
            .next()
            .expect("nonempty log");
        parse_reflog_entry(last)
    }

    pub fn start(&self, selected: &WorktreeOp) -> Result<BranchCursor, Error> {
        let last = self.last()?;
        if !matches_op(&last, selected) {
            return Err(Error::Format(
                "select the branch's current captured commit to follow it".into(),
            ));
        }
        Ok(BranchCursor {
            offset: self.data.len(),
            digest: *blake3::hash(&self.data).as_bytes(),
        })
    }

    /// Check each recorded move against the **next** branch event, and return the cursor to
    /// persist with that publication. Callers may ignore edits and moves on other branches only.
    pub fn updates(
        &self,
        cursor: &BranchCursor,
    ) -> Result<impl Iterator<Item = BranchUpdate> + use<'_>, Error> {
        let Some(prefix) = self.data.get(..cursor.offset) else {
            return Err(gap());
        };
        let mut hash = blake3::Hasher::new();
        hash.update(prefix);
        if hash.finalize().as_bytes() != &cursor.digest {
            return Err(gap());
        }
        let mut offset = cursor.offset;
        Ok(self.data[offset..]
            .split_inclusive(|byte| *byte == b'\n')
            .map(move |line| {
                hash.update(line);
                offset += line.len();
                BranchUpdate {
                    cursor: BranchCursor {
                        offset,
                        digest: *hash.finalize().as_bytes(),
                    },
                    line: parse_reflog_entry(line),
                }
            }))
    }
}

fn gap() -> Error {
    Error::Format("the named branch's reflog no longer has the recorded prefix".into())
}

pub struct BranchUpdate {
    cursor: BranchCursor,
    line: Result<ReflogEntry, Error>,
}

impl BranchUpdate {
    /// Require independent branch evidence *and* a single actual parent equal to the published tip.
    pub fn successor(
        self,
        lease: &Lease,
        op: &WorktreeOp,
        expected: &str,
    ) -> Result<(String, BranchCursor), Error> {
        let line = self.line?;
        let invalid = || {
            Error::Format(
                "the named branch did not advance by a direct commit in this worktree".into(),
            )
        };
        if !matches_op(&line, op) || line.old != expected || line.new == expected {
            return Err(invalid());
        }
        let git = Git::new(&lease.identity.root);
        let object = git.run(&[
            "--no-replace-objects",
            "--no-lazy-fetch",
            "cat-file",
            "commit",
            &line.new,
        ])?;
        let mut parents = object
            .split(|byte| *byte == b'\n')
            .take_while(|line| !line.is_empty())
            .filter_map(|line| line.strip_prefix(b"parent "));
        if parents.next() != Some(expected.as_bytes()) || parents.next().is_some() {
            return Err(invalid());
        }
        Ok((line.new, self.cursor))
    }
}

fn matches_op(line: &ReflogEntry, op: &WorktreeOp) -> bool {
    op.kind == OpKind::Commit
        && line.message.starts_with("commit: ")
        && op.at.as_second() == line.at
        && op.git.as_ref().is_some_and(|git| {
            git.from.as_deref() == Some(&line.old)
                && git.to.as_deref() == Some(&line.new)
                && git.head.as_deref() == Some(&line.new)
                && git.reflog.as_deref() == Some(&line.message)
        })
}
