//! Private summaries over recorder data. Neither session turns nor file objects are read.

use std::collections::BTreeMap;

use big_cabinet_core::doc::ListDatums;
use big_cabinet_core::drawer::node::DrawerId;
use jiff::Timestamp;
use serde::Serialize;

use super::*;
use crate::work::AgentSession;
use crate::work::OpKind;
use crate::work::Worktree;
use crate::work::WorktreeOp;

#[derive(Debug, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Activity {
    Operation {
        selector: String,
        at: Timestamp,
        checkout: String,
        kind: OpKind,
        #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
        reference: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        from: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        to: Option<String>,
        files: usize,
        deleted: usize,
    },
    Session {
        harness: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        title: Option<String>,
    },
}

fn accepted<T: DeserializeOwned>(
    read: &mut DatumsRead,
    doc: &DocId,
    key: &DatumKey,
) -> Result<T, IntxtError> {
    let Some(DatumRead::Accepted { value, .. }) = read.datums.remove(key) else {
        return Err(IntxtError::Capture(format!(
            "{key} in {doc} is not available as an accepted record"
        )));
    };
    serde_json::from_value(value)
        .map_err(|error| IntxtError::Capture(format!("reading {key} in {doc}: {error}")))
}

impl<H: HttpTransport> Caller<H> {
    /// The latest recorded operations and up to `limit` session headers (unordered in time).
    /// `capability` should reach only the capture drawer and the three summary record kinds.
    pub async fn recent(&self, capture: DrawerId, limit: u32) -> Result<Vec<Activity>, IntxtError> {
        if !(1..=100).contains(&limit) {
            return Err(IntxtError::Capture(
                "limit must be between 1 and 100".into(),
            ));
        }
        let limit = limit as usize;
        let worktree_key = key::<Worktree>();
        let session_key = key::<AgentSession>();
        let headers = self
            .capture_headers(capture, [worktree_key.clone(), session_key.clone()])
            .await?;

        let mut operations = BTreeMap::new();
        let mut sessions = Vec::new();
        let mut worktrees = BTreeSet::new();
        for (doc, mut keys) in headers {
            if sessions.len() == limit {
                keys.remove(&session_key);
            }
            if keys.is_empty() {
                continue;
            }
            let mut read = self
                .client
                .call(
                    RequestContext::root(),
                    ReadDatums {
                        capability: self.capability,
                        doc_id: doc.clone(),
                        at: At::Current,
                        datums: Some(keys.clone()),
                        optimistic: false,
                    },
                )
                .await?;
            if keys.contains(&worktree_key) {
                let tree: Worktree = accepted(&mut read, &doc, &worktree_key)?;
                if !worktrees.insert(tree.id.clone()) {
                    return Err(IntxtError::Capture(format!(
                        "multiple worktrees recorded as {}",
                        tree.id
                    )));
                }
                let mut remaining = limit;
                let mut next = None;
                for log in tree.op_logs.iter().rev() {
                    if remaining == 0 {
                        break;
                    }
                    let tail = self.log_tail(log, next, remaining).await?;
                    remaining -= tail.len();
                    next = Some(log.from);
                    for (seq, op) in tail {
                        let (reference, from, to) = op
                            .git
                            .map(|git| (git.reference, git.from, git.to))
                            .unwrap_or_default();
                        operations.insert(
                            (op.at, tree.id.clone(), seq),
                            Activity::Operation {
                                selector: format!("{}:{seq}", tree.id),
                                at: op.at,
                                checkout: tree.path.clone(),
                                kind: op.kind,
                                reference,
                                from,
                                to,
                                files: op.files.len(),
                                deleted: op.deleted.len(),
                            },
                        );
                        if operations.len() > limit {
                            operations.pop_first();
                        }
                    }
                }
            }
            if keys.contains(&session_key) {
                let session: AgentSession = accepted(&mut read, &doc, &session_key)?;
                sessions.push(Activity::Session {
                    harness: session.harness,
                    title: session.title,
                });
            }
        }
        Ok(operations.into_values().rev().chain(sessions).collect())
    }

    /// Re-resolve an exact inventory selector from capture. Read only worktree headers and the
    /// selected operation; never infer a replacement from HEAD or the latest inventory page.
    pub async fn select_op(
        &self,
        capture: DrawerId,
        selector: &str,
    ) -> Result<(Worktree, WorktreeOp), IntxtError> {
        let missing = || IntxtError::Capture(format!("no recorded operation {selector:?}"));
        let (id, slot) = selector.split_once(':').ok_or_else(&missing)?;
        let seq = slot.parse::<u64>().map_err(|_| missing())?;
        if id.is_empty() || slot != seq.to_string() {
            return Err(missing());
        }
        let key = key::<Worktree>();
        let mut matching = None;
        for (doc, _) in self.capture_headers(capture, [key.clone()]).await? {
            let mut read = self.read_capture_key(&doc, &key).await?;
            let tree: Worktree = accepted(&mut read, &doc, &key)?;
            if tree.id == id && matching.replace(tree).is_some() {
                return Err(IntxtError::Capture(format!(
                    "multiple worktrees recorded as {id:?}"
                )));
            }
        }
        let tree = matching.ok_or_else(&missing)?;
        if !tree
            .op_logs
            .windows(2)
            .all(|logs| logs[0].from < logs[1].from)
        {
            return Err(IntxtError::Capture(format!(
                "unordered op-log ranges for {id:?}"
            )));
        }
        let position = tree.op_logs.partition_point(|log| log.from <= seq);
        let log = position
            .checked_sub(1)
            .and_then(|index| tree.op_logs.get(index))
            .ok_or_else(&missing)?;
        let doc = log
            .doc
            .parse()
            .map_err(|error| IntxtError::Capture(format!("invalid op-log ID: {error}")))?;
        let key = DatumKey::from_text(WorktreeOp::ID, slot).expect("a sequence is a datum slot");
        let mut read = self.read_capture_key(&doc, &key).await?;
        Ok((tree, accepted(&mut read, &doc, &key)?))
    }

    /// Read at most 256 exact contiguous operation slots for one worktree.
    /// Caller supplies the private worktree document and an upper bound from the host checkpoint.
    pub async fn read_ops(
        &self,
        doc: &DocId,
        worktree: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<WorktreeOp>, IntxtError> {
        if range
            .end
            .checked_sub(range.start)
            .is_none_or(|length| length > 256)
        {
            return Err(IntxtError::Capture(
                "expected at most 256 consecutive op slots".into(),
            ));
        }
        let key = key::<Worktree>();
        let mut header = self.read_capture_key(doc, &key).await?;
        let tree: Worktree = accepted(&mut header, doc, &key)?;
        if tree.id != worktree
            || !tree
                .op_logs
                .windows(2)
                .all(|logs| logs[0].from < logs[1].from)
        {
            return Err(IntxtError::Capture("invalid worktree op-log header".into()));
        }
        let mut ops = Vec::new();
        let mut next = range.start;
        while next < range.end {
            let position = tree.op_logs.partition_point(|log| log.from <= next);
            let log = position
                .checked_sub(1)
                .and_then(|i| tree.op_logs.get(i))
                .ok_or_else(|| {
                    IntxtError::Capture(format!("no recorded operation {worktree}:{next}"))
                })?;
            let log_doc: DocId = log
                .doc
                .parse()
                .map_err(|error| IntxtError::Capture(format!("invalid op-log ID: {error}")))?;
            let end = tree
                .op_logs
                .get(position)
                .map_or(range.end, |log| log.from.min(range.end));
            let keys: Vec<_> = (next..end)
                .map(|seq| {
                    DatumKey::from_text(WorktreeOp::ID, seq.to_string())
                        .expect("a sequence is a datum slot")
                })
                .collect();
            let mut read = self
                .client
                .call(
                    RequestContext::root(),
                    ReadDatums {
                        capability: self.capability,
                        doc_id: log_doc.clone(),
                        at: At::Current,
                        datums: Some(keys.iter().cloned().collect()),
                        optimistic: false,
                    },
                )
                .await?;
            for key in keys {
                ops.push(accepted(&mut read, &log_doc, &key)?);
            }
            next = end;
        }
        Ok(ops)
    }

    pub(super) async fn read_capture_key(
        &self,
        doc: &DocId,
        key: &DatumKey,
    ) -> Result<DatumsRead, IntxtError> {
        Ok(self
            .client
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability: self.capability,
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums: Some([key.clone()].into()),
                    optimistic: false,
                },
            )
            .await?)
    }

    pub(super) async fn capture_headers<const N: usize>(
        &self,
        capture: DrawerId,
        keys: [DatumKey; N],
    ) -> Result<BTreeMap<DocId, BTreeSet<DatumKey>>, IntxtError> {
        let keys = BTreeSet::from(keys);
        let mut headers: BTreeMap<DocId, BTreeSet<DatumKey>> = BTreeMap::new();
        let mut after = 0;
        loop {
            let page = self
                .client
                .call(
                    RequestContext::root(),
                    PollDatums {
                        capability: self.capability,
                        predicate: Predicate::InDrawer {
                            drawer_id: DocId::new(capture.node().0),
                            transitive: false,
                            at_least: DrawerAccess::Read,
                        },
                        datums: DatumSelection::Of {
                            tags: BTreeSet::new(),
                            keys: keys.clone(),
                        },
                        after,
                        limit: 0,
                        hold_ms: 0,
                    },
                )
                .await?;
            for event in page.events {
                match event {
                    DatumEvent::Datum {
                        doc_id,
                        datum_key,
                        datum: ObservedDatum::Present { .. },
                        ..
                    } => {
                        headers.entry(doc_id).or_default().insert(datum_key);
                    }
                    DatumEvent::Datum {
                        doc_id,
                        datum_key,
                        datum: ObservedDatum::Removed { .. },
                        ..
                    } => {
                        if let Some(keys) = headers.get_mut(&doc_id) {
                            keys.remove(&datum_key);
                            if keys.is_empty() {
                                headers.remove(&doc_id);
                            }
                        }
                    }
                    DatumEvent::Leave { doc_id, .. } => {
                        headers.remove(&doc_id);
                    }
                }
            }
            if page.caught_up {
                return Ok(headers);
            }
            assert!(page.through > after, "a nonterminal poll must advance");
            after = page.through;
        }
    }

    async fn log_tail(
        &self,
        log: &crate::work::OpLogDoc,
        next: Option<u64>,
        limit: usize,
    ) -> Result<Vec<(u64, WorktreeOp)>, IntxtError> {
        let doc: DocId = log.doc.parse().map_err(|error| {
            IntxtError::Capture(format!("invalid op-log id {}: {error}", log.doc))
        })?;
        let listing = self
            .client
            .call(
                RequestContext::root(),
                ListDatums {
                    capability: self.capability,
                    doc_id: doc.clone(),
                    at: At::Current,
                    with_authors: false,
                },
            )
            .await?;
        let tag = key::<WorktreeOp>();
        let mut keys = BTreeMap::new();
        let gap = || IntxtError::Capture(format!("gap in {doc}, op log starting at {}", log.from));
        for entry in listing
            .datums
            .into_keys()
            .filter(|entry| entry.tag() == tag.tag())
        {
            let seq = std::str::from_utf8(entry.slot_bytes())
                .ok()
                .and_then(|slot| slot.parse::<u64>().ok())
                .ok_or_else(&gap)?;
            if seq < log.from || keys.insert(seq, entry).is_some() {
                return Err(gap());
            }
        }
        let count = u64::try_from(keys.len()).expect("a log length fits in u64");
        let end = log.from.checked_add(count).ok_or_else(&gap)?;
        // A shard starts at `from` and every sequence up to the next shard is present. Count plus
        // min/max tests for holes without loading each value, including at the 255/256 boundary.
        if count == 0
            || keys.last_key_value().map(|(seq, _)| *seq) != Some(end - 1)
            || next.is_some_and(|next| next != end)
        {
            return Err(gap());
        }
        let tail: Vec<_> = keys.into_iter().rev().take(limit).collect();
        let mut read = self
            .client
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability: self.capability,
                    doc_id: doc.clone(),
                    at: At::Heads(listing.heads),
                    datums: Some(tail.iter().map(|(_, key)| key.clone()).collect()),
                    optimistic: false,
                },
            )
            .await?;
        tail.into_iter()
            .map(|(seq, key)| Ok((seq, accepted(&mut read, &doc, &key)?)))
            .collect()
    }
}
