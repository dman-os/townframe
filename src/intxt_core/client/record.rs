//! The recorder (ADR intxt-capture-adapter §4): turns what one capture invocation observed into the
//! datums of [`crate::work`], written into the node's capture drawer.
//!
//! The host calls it once per invocation, holding every touched worktree's lock, so the calls for
//! one worktree arrive one at a time and its op log stays single-writer. Every document is written
//! at most once per call (`writeDatums` carries all of a document's datums), and every request is a
//! function of the batch and the documents it names, with `AtCurrent` writes and a command id drawn
//! from the batch's key, so a retried call under the same key replays the same commands. A retry
//! after a complete earlier success is answered without writing: the worktree datum is written
//! last, and the batch counts as recorded when that datum lists the op log holding its last op and
//! the op is there.
//!
//! Nothing here writes file content: an op carries the git blob ids the host recorded (the
//! work-capture ADR §3, §4), and the objects stay in git.
//!
//! Order within a worktree: identity documents, git layer, op logs, the worktree datum. The session
//! is recorded before the worktrees, since an op's `cause` names a turn of the session document.
//!
//! Every call is made as the node's operator (each handle is minted from the request's own
//! credential, `capability: None`), so the recorder adds no authority of its own. The documents are
//! shared into the capture drawer through the `drawer <id>` placement, not owned by it: originals
//! are never owned documents of an intxt (the redaction rule), and the capture drawer is the node's
//! own, synced to no one until the operator shares from it.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::ActorUrl;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::doc::WriteReceipt;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::reference::DatumReference;
use big_cabinet_core::reference::Location;
use big_cabinet_core::reference::ReferenceDocId;
use serde::Serialize;
use serde_json::Value;
use service_client_core_rs::Client;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::Xrpc;
use service_core_rs::RequestContext;

use crate::capture::Batch;
use crate::capture::Cause;
use crate::capture::CauseBackfill;
use crate::capture::Imported;
use crate::capture::RecordedIds;
use crate::capture::RecordedWorktree;
use crate::capture::WorktreeBatch;
use crate::capture::WorktreeDocs;
use crate::client::IntxtError;
use crate::work;

/// Ops per op-log document (ADR work-capture-datums §3).
const OPS_PER_LOG: u64 = 256;

fn invalid(reason: impl Into<String>) -> IntxtError {
    IntxtError::Invalid(reason.into())
}

fn doc_id(text: &str) -> Result<DocId, IntxtError> {
    text.parse()
        .map_err(|error| invalid(format!("`{text}` is not a document id: {error}")))
}

fn key(tag: &str, slot: &str) -> Result<DatumKey, IntxtError> {
    DatumKey::from_text(tag, slot).map_err(|error| invalid(format!("{tag}/{slot}: {error}")))
}

fn reference(doc: &DocId, tag: &str, slot: &str) -> Result<DatumReference, IntxtError> {
    Ok(DatumReference::new(
        ReferenceDocId::Concrete(doc.clone()),
        key(tag, slot)?,
    ))
}

/// `value` at `slot` of record `tag`; the key names the type, so the value carries no tag.
fn entry(value: Value, tag: &str, slot: &str) -> Result<(DatumKey, Value), IntxtError> {
    Ok((key(tag, slot)?, value))
}

fn to_value(value: &impl Serialize) -> Value {
    serde_json::to_value(value).expect("a work datum serializes")
}

/// `text` with every byte outside a URL fragment's unreserved characters (RFC 3986's `pchar`
/// without the sub-delimiters) percent-encoded.
fn percent_encode(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b':' | b'@' => {
                (byte as char).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// Records batches into one capture drawer as the node's operator. `machine` is the node the
/// clones are on (`gitClone.machine`): the host knows it, the recorder does not. `command_base`
/// starts every command id, so a retry of one batch under the same base reuses its commands.
pub struct Recorder<H> {
    client: Client<Xrpc<H>>,
    drawer: DrawerId,
    placement: String,
    machine: ActorUrl,
    command_base: String,
}

impl<H: HttpTransport + Clone> Recorder<H> {
    pub fn new(transport: H, drawer: DrawerId, machine: ActorUrl, command_base: String) -> Self {
        Self {
            client: Client::new(Xrpc(transport)),
            placement: format!("drawer {drawer}"),
            drawer,
            machine,
            command_base,
        }
    }

    /// Records `batch` and answers the documents it recorded it in.
    pub async fn record(&self, batch: &Batch) -> Result<RecordedIds, IntxtError> {
        let create_capability = self
            .mint(DocScope {
                create: [self.placement.clone()].into(),
                ..DocScope::default()
            })
            .await?;
        let recording = Recording {
            recorder: self,
            create_capability,
        };
        let sessions = recording.record_session(batch).await?;
        let mut worktrees = BTreeMap::new();
        for worktree in &batch.worktrees {
            worktrees.insert(
                worktree.identity.root.clone(),
                recording.record_worktree(worktree, &sessions).await?,
            );
        }
        Ok(RecordedIds {
            session: sessions.main.map(|doc| doc.to_string()),
            subagents: sessions
                .subagents
                .into_iter()
                .map(|(agent, doc)| (agent, doc.to_string()))
                .collect(),
            worktrees,
            extra: Default::default(),
        })
    }

    /// The command id of `step` writing `content`: the base, the step's fixed suffix and a short
    /// digest of the request's content. An identical retry is the same command and replays; a write
    /// whose content changed since a partial first attempt is a new command instead of a
    /// `CommandReused` refusal.
    fn command(&self, step: &str, content: &impl Serialize) -> Result<CommandId, IntxtError> {
        let digest = blake3::hash(&serde_json::to_vec(content).expect("a request serializes"));
        CommandId::try_from(format!(
            "{}/{step}/{}",
            self.command_base,
            &digest.to_hex().as_str()[..16]
        ))
        .map_err(|error| invalid(format!("the command base makes no command id: {error}")))
    }

    /// Mints a handle narrowed to `scope`, from the operator's own credential.
    async fn mint(&self, scope: DocScope) -> Result<CapId, IntxtError> {
        Ok(self
            .client
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await?
            .capability_id)
    }

    /// A handle to write into `doc` the datums at `keys`, limited to those keys' kinds: a write of
    /// any other kind into `doc` is refused, so the handle cannot be spent on more than the write
    /// it was minted for.
    async fn write_capability<'k>(
        &self,
        doc: &DocId,
        keys: impl IntoIterator<Item = &'k DatumKey>,
    ) -> Result<CapId, IntxtError> {
        self.mint(DocScope {
            write: [(
                doc.clone(),
                DatumKinds::Only(keys.into_iter().map(|key| key.tag().clone()).collect()),
            )]
            .into(),
            ..DocScope::default()
        })
        .await
    }
}

/// One batch's recording: the create handle minted for its placement, shared by every document the
/// batch founds.
struct Recording<'a, H> {
    recorder: &'a Recorder<H>,
    create_capability: CapId,
}

impl<H: HttpTransport + Clone> Recording<'_, H> {
    async fn create(
        &self,
        step: &str,
        datums: BTreeMap<DatumKey, Value>,
    ) -> Result<WriteReceipt, IntxtError> {
        let recorder = self.recorder;
        Ok(recorder
            .client
            .call(
                RequestContext::root(),
                CreateDoc {
                    capability: self.create_capability,
                    command: recorder.command(step, &datums)?,
                    placement: recorder.placement.clone(),
                    datums,
                },
            )
            .await?)
    }

    /// One `writeDatums` to `doc` at its current heads: documents here have one writer.
    async fn write(
        &self,
        step: &str,
        doc: &DocId,
        set: BTreeMap<DatumKey, Value>,
    ) -> Result<WriteReceipt, IntxtError> {
        let recorder = self.recorder;
        let capability = recorder.write_capability(doc, set.keys()).await?;
        Ok(recorder
            .client
            .call(
                RequestContext::root(),
                WriteDatums {
                    capability,
                    command: Some(recorder.command(step, &set)?),
                    drawer: recorder.drawer,
                    doc_id: doc.clone(),
                    mode: WriteMode::AtCurrent,
                    set,
                    remove: BTreeSet::new(),
                },
            )
            .await?)
    }

    /// The accepted values of `keys` in `doc` now; a key the document lacks is absent.
    async fn read(
        &self,
        doc: &DocId,
        keys: &[DatumKey],
    ) -> Result<BTreeMap<DatumKey, Value>, IntxtError> {
        let capability = self
            .recorder
            .mint(DocScope {
                read: DocScope::read_all([doc.clone()]),
                ..DocScope::default()
            })
            .await?;
        let read = self
            .recorder
            .client
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability,
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums: Some(keys.iter().cloned().collect()),
                    optimistic: false,
                },
            )
            .await?;
        let mut present = BTreeMap::new();
        for (key, read) in read.datums {
            match read {
                DatumRead::Accepted { value, .. } => {
                    present.insert(key, value);
                }
                DatumRead::Absent { .. } => {}
                other => {
                    return Err(invalid(format!(
                        "{key} in {doc} is not readable: {other:?}"
                    )));
                }
            }
        }
        Ok(present)
    }

    /// Writes the datums of one transcript import into its session document, creating the document
    /// when the host holds none. None when there is nothing to record.
    async fn session_doc(
        &self,
        step: &str,
        doc: Option<&str>,
        imported: &Imported,
    ) -> Result<Option<DocId>, IntxtError> {
        let existing = doc.map(doc_id).transpose()?;
        if imported.is_empty() {
            return Ok(existing);
        }
        let mut set = BTreeMap::new();
        if let Some(session) = &imported.session {
            set.extend([entry(to_value(session), work::AgentSession::ID, "main")?]);
        }
        for (turn, value) in &imported.turns {
            set.extend([entry(to_value(value), work::PromptTurn::ID, turn)?]);
        }
        if let Some(plan) = &imported.plan {
            set.extend([entry(to_value(plan), work::Plan::ID, "main")?]);
        }
        Ok(Some(match existing {
            Some(doc) => {
                self.write(step, &doc, set).await?;
                doc
            }
            None => self.create(step, set).await?.doc_id,
        }))
    }

    async fn record_session(&self, batch: &Batch) -> Result<SessionDocs, IntxtError> {
        let session = &batch.session;
        let main = self
            .session_doc("session", session.doc.as_deref(), &session.imported)
            .await?;
        let mut subagents = BTreeMap::new();
        for agent in &session.subagents {
            let step = format!("agent-{}", agent.agent_id);
            if let Some(doc) = self
                .session_doc(&step, agent.doc.as_deref(), &agent.imported)
                .await?
            {
                subagents.insert(agent.agent_id.clone(), doc);
            }
        }
        Ok(SessionDocs { main, subagents })
    }
}

/// The session documents a batch recorded, to name a cause's turn.
struct SessionDocs {
    main: Option<DocId>,
    subagents: BTreeMap<String, DocId>,
}

impl SessionDocs {
    /// The tool call a cause names, as a location in its session document: `toolCalls[id]` of
    /// `promptTurn/<turn>`. None when the transcript did not show the call's turn yet.
    fn cause(&self, cause: &Cause) -> Result<Option<Location>, IntxtError> {
        let doc = match &cause.agent_id {
            Some(agent) => self.subagents.get(agent),
            None => self.main.as_ref(),
        };
        let (Some(doc), Some(turn)) = (doc, &cause.turn) else {
            return Ok(None);
        };
        let reference = reference(doc, work::PromptTurn::ID, turn)?;
        let fragment = format!(
            "toolCalls/{}",
            percent_encode(&format!("{{\"id\":\"{}\"}}", cause.tool_use_id))
        );
        Location::new(reference, Some(fragment))
            .map(Some)
            .map_err(|error| invalid(format!("the cause of {}: {error}", cause.tool_use_id)))
    }
}

/// What the worktree's own datum says, and what a call changes in it.
struct WorktreeState {
    doc: DocId,
    datum: work::Worktree,
    changed: bool,
}

impl<H: HttpTransport + Clone> Recording<'_, H> {
    /// The repository, clone and worktree documents, created when missing. The repository's
    /// `gitRepo` slot is its smallest root commit, which every clone of the project on every machine
    /// derives alike; a repository with no commit yet has none, so it has no repository document
    /// until it has one, and the clone's `repo` is set then.
    async fn identity_docs(
        &self,
        worktree: &WorktreeBatch,
    ) -> Result<(Option<DocId>, DocId, WorktreeState), IntxtError> {
        let identity = &worktree.identity;
        let step = |what: &str| format!("{}/{what}", identity.worktree_id);
        let root = identity.roots.iter().min();
        let repo = match (&worktree.docs.repo, root) {
            (Some(doc), _) => Some(doc_id(doc)?),
            (None, Some(root)) => {
                let repo = work::GitRepo {
                    roots: identity.roots.clone(),
                    remotes: identity.remotes.clone(),
                    extra: Default::default(),
                };
                Some(
                    self.create(
                        &step("repo"),
                        [entry(to_value(&repo), work::GitRepo::ID, root)?].into(),
                    )
                    .await?
                    .doc_id,
                )
            }
            (None, None) => None,
        };
        let repo_ref = match (&repo, root) {
            (Some(doc), Some(root)) => Some(reference(doc, work::GitRepo::ID, root)?),
            (None, _) => None,
            (Some(_), None) => return Err(invalid("a repository document without a root commit")),
        };
        let clone_datum = || {
            entry(
                to_value(&work::GitClone {
                    repo: repo_ref.clone(),
                    machine: self.recorder.machine.clone(),
                    path: identity.clone_path.clone(),
                    vcs: vec![work::Vcs::Git],
                    extra: Default::default(),
                }),
                work::GitClone::ID,
                &identity.clone_id,
            )
        };
        let clone = match &worktree.docs.clone {
            Some(doc) => {
                let doc = doc_id(doc)?;
                if worktree.docs.repo.is_none() && repo.is_some() {
                    // The repository document is new: the clone points at it from now on.
                    self.write(&step("clone-repo"), &doc, [clone_datum()?].into())
                        .await?;
                }
                doc
            }
            None => {
                self.create(&step("clone"), [clone_datum()?].into())
                    .await?
                    .doc_id
            }
        };
        let worktree_key = key(work::Worktree::ID, "main")?;
        let state = match &worktree.docs.worktree {
            Some(doc) => {
                let doc = doc_id(doc)?;
                let mut read = self.read(&doc, std::slice::from_ref(&worktree_key)).await?;
                let value = read
                    .remove(&worktree_key)
                    .ok_or_else(|| invalid(format!("{doc} holds no worktree datum")))?;
                let datum = serde_json::from_value(value)
                    .map_err(|error| invalid(format!("the worktree datum of {doc}: {error}")))?;
                WorktreeState {
                    doc,
                    datum,
                    changed: false,
                }
            }
            None => {
                let datum = work::Worktree {
                    clone: reference(&clone, work::GitClone::ID, &identity.clone_id)?,
                    id: identity.worktree_id.clone(),
                    path: identity.root.clone(),
                    op_logs: Vec::new(),
                    extra: Default::default(),
                };
                let doc = self
                    .create(&step("worktree"), [(worktree_key, to_value(&datum))].into())
                    .await?
                    .doc_id;
                WorktreeState {
                    doc,
                    datum,
                    changed: false,
                }
            }
        };
        Ok((repo, clone, state))
    }

    /// Whether an earlier call already recorded this batch completely: the worktree datum, which a
    /// call writes last, lists the op log holding the batch's last op, and the op is there.
    async fn already_recorded(
        &self,
        worktree: &WorktreeBatch,
        state: &WorktreeState,
    ) -> Result<bool, IntxtError> {
        if worktree.ops.is_empty() {
            return Ok(false);
        }
        let last = worktree.next_seq + worktree.ops.len() as u64 - 1;
        let Some(log) = state.datum.op_logs.iter().rfind(|log| log.from <= last) else {
            return Ok(false);
        };
        let op = key(work::WorktreeOp::ID, &last.to_string())?;
        Ok(self
            .read(&doc_id(&log.doc)?, std::slice::from_ref(&op))
            .await?
            .contains_key(&op))
    }

    /// The batch's commits into the repository document (a recorded commit is never rewritten) and
    /// its refs into the clone's (ADR work-capture-datums §7).
    async fn write_git(
        &self,
        worktree: &WorktreeBatch,
        repo: Option<&DocId>,
        clone: &DocId,
    ) -> Result<(), IntxtError> {
        let step = |what: &str| format!("{}/{what}", worktree.identity.worktree_id);
        let commits = worktree
            .commits
            .iter()
            .map(|(sha, commit)| Ok((key(work::GitCommit::ID, sha)?, to_value(commit))))
            .collect::<Result<BTreeMap<_, _>, IntxtError>>()?;
        if !commits.is_empty() {
            let repo = repo.ok_or_else(|| {
                invalid("commits were observed in a repository without a root commit")
            })?;
            let known = self
                .read(repo, &commits.keys().cloned().collect::<Vec<_>>())
                .await?;
            let new: BTreeMap<_, _> = commits
                .into_iter()
                .filter(|(key, _)| !known.contains_key(key))
                .collect();
            if !new.is_empty() {
                self.write(&step("commits"), repo, new).await?;
            }
        }
        if !worktree.rewrites.is_empty() {
            let repo = repo.ok_or_else(|| {
                invalid("rewrites were observed in a repository without a root commit")
            })?;
            self.write_rewrites(&step("rewrites"), worktree, repo)
                .await?;
        }
        let refs = worktree
            .refs
            .iter()
            .map(|(name, reference)| {
                Ok((
                    key(
                        work::GitRef::ID,
                        &format!("{}/{name}", worktree.identity.clone_id),
                    )?,
                    to_value(reference),
                ))
            })
            .collect::<Result<BTreeMap<_, _>, IntxtError>>()?;
        if !refs.is_empty() {
            let known = self
                .read(clone, &refs.keys().cloned().collect::<Vec<_>>())
                .await?;
            let moved: BTreeMap<_, _> = refs
                .into_iter()
                .filter(|(key, value)| known.get(key) != Some(value))
                .collect();
            if !moved.is_empty() {
                self.write(&step("refs"), clone, moved).await?;
            }
        }
        Ok(())
    }

    /// The batch's hook-reported rewrites into the repository document, beside the commits: for each
    /// pair `rewrite/<old>` and `rewrittenFrom/<new>`, both `how: hook`. Like a commit, a recorded
    /// link is never rewritten: the first successor reported for an old commit stands.
    /// `rewrittenFrom/<new>` has one slot per new commit, so when git reports several old commits for
    /// one new one (a squash), the first listed is its predecessor and the others keep only their
    /// `rewrite` link to it.
    async fn write_rewrites(
        &self,
        step: &str,
        worktree: &WorktreeBatch,
        repo: &DocId,
    ) -> Result<(), IntxtError> {
        let mut wanted = BTreeMap::new();
        let mut from = BTreeSet::new();
        for pair in &worktree.rewrites {
            wanted
                .entry(key(work::Rewrite::ID, &pair.old)?)
                .or_insert_with(|| {
                    to_value(&work::Rewrite {
                        successor: pair.new.clone(),
                        how: work::RewriteHow::Hook,
                        extra: Default::default(),
                    })
                });
            if from.insert(&pair.new) {
                wanted.insert(
                    key(work::RewrittenFrom::ID, &pair.new)?,
                    to_value(&work::RewrittenFrom {
                        predecessor: pair.old.clone(),
                        how: work::RewriteHow::Hook,
                        extra: Default::default(),
                    }),
                );
            }
        }
        let known = self
            .read(repo, &wanted.keys().cloned().collect::<Vec<_>>())
            .await?;
        wanted.retain(|key, _| !known.contains_key(key));
        if !wanted.is_empty() {
            self.write(step, repo, wanted).await?;
        }
        Ok(())
    }

    /// Writes the batch's ops as `worktreeOp/<seq>` from its next sequence number, a new op-log
    /// document opened for each run of `OPS_PER_LOG` ops, and lists the new documents in the worktree
    /// datum.
    async fn write_ops(
        &self,
        worktree: &WorktreeBatch,
        state: &mut WorktreeState,
        sessions: &SessionDocs,
    ) -> Result<(), IntxtError> {
        let mut by_log: BTreeMap<u64, BTreeMap<DatumKey, Value>> = BTreeMap::new();
        let mut first_seq: BTreeMap<u64, u64> = BTreeMap::new();
        for (index, op) in worktree.ops.iter().enumerate() {
            let seq = worktree.next_seq + index as u64;
            let mut files = BTreeMap::new();
            let mut deleted = Vec::new();
            for change in &op.changes {
                match &change.blob {
                    Some(blob) => {
                        files.insert(change.path.clone(), blob.clone());
                    }
                    None => deleted.push(change.path.clone()),
                }
            }
            let value = work::WorktreeOp {
                at: op.at,
                kind: op.kind.clone(),
                cause: op
                    .cause
                    .as_ref()
                    .map(|cause| sessions.cause(cause))
                    .transpose()?
                    .flatten(),
                files,
                deleted,
                git: op.git.clone(),
                jj: None,
                extra: Default::default(),
            };
            let log = seq / OPS_PER_LOG;
            first_seq.entry(log).or_insert(seq);
            by_log.entry(log).or_default().extend([entry(
                to_value(&value),
                work::WorktreeOp::ID,
                &seq.to_string(),
            )?]);
        }
        for (log, ops) in by_log {
            let from = first_seq[&log];
            let step = format!("{}/oplog-{log}", worktree.identity.worktree_id);
            let existing = state
                .datum
                .op_logs
                .last()
                .filter(|last| last.from / OPS_PER_LOG == log)
                .map(|last| doc_id(&last.doc))
                .transpose()?;
            match existing {
                Some(doc) => {
                    self.write(&step, &doc, ops).await?;
                }
                None => {
                    let doc = self.create(&step, ops).await?.doc_id;
                    state.datum.op_logs.push(work::OpLogDoc {
                        doc: doc.to_string(),
                        from,
                        extra: Default::default(),
                    });
                    state.changed = true;
                }
            }
        }
        Ok(())
    }

    /// Sets the causes the batch backfills on the ops an earlier batch recorded without one (the
    /// transcript did not show their tool call yet), rewriting each op datum in its log with the
    /// `Location` the cause names. An op log has one writer, the recorder, which is what makes
    /// rewriting a recorded op safe: no other writer's value is replaced, and readers read the
    /// current value of an op.
    async fn write_cause_backfills(
        &self,
        worktree: &WorktreeBatch,
        state: &WorktreeState,
        sessions: &SessionDocs,
    ) -> Result<(), IntxtError> {
        let mut by_log: BTreeMap<&str, Vec<&CauseBackfill>> = BTreeMap::new();
        for backfill in &worktree.cause_backfills {
            let log = state
                .datum
                .op_logs
                .iter()
                .rfind(|log| log.from <= backfill.seq)
                .ok_or_else(|| invalid(format!("no op log holds op {}", backfill.seq)))?;
            by_log.entry(&log.doc).or_default().push(backfill);
        }
        for (log, backfills) in by_log {
            let doc = doc_id(log)?;
            let keys = backfills
                .iter()
                .map(|backfill| key(work::WorktreeOp::ID, &backfill.seq.to_string()))
                .collect::<Result<Vec<_>, _>>()?;
            let mut ops = self.read(&doc, &keys).await?;
            for (backfill, key) in backfills.iter().zip(&keys) {
                let value = ops
                    .get_mut(key)
                    .ok_or_else(|| invalid(format!("{key} is not in {doc}")))?;
                let mut op: work::WorktreeOp = serde_json::from_value(value.clone())
                    .map_err(|error| invalid(format!("{key} in {doc}: {error}")))?;
                op.cause = Some(sessions.cause(&backfill.cause)?.ok_or_else(|| {
                    invalid(format!(
                        "the cause of {} still names no turn",
                        backfill.cause.tool_use_id
                    ))
                })?);
                *value = to_value(&op);
            }
            self.write(
                &format!("{}/causes-{doc}", worktree.identity.worktree_id),
                &doc,
                ops,
            )
            .await?;
        }
        Ok(())
    }

    async fn record_worktree(
        &self,
        worktree: &WorktreeBatch,
        sessions: &SessionDocs,
    ) -> Result<RecordedWorktree, IntxtError> {
        let (repo, clone, mut state) = self.identity_docs(worktree).await?;
        let docs = WorktreeDocs {
            worktree: Some(state.doc.to_string()),
            clone: Some(clone.to_string()),
            repo: repo.as_ref().map(ToString::to_string),
            extra: Default::default(),
        };
        let recorded = RecordedWorktree {
            docs,
            next_seq: worktree.next_seq + worktree.ops.len() as u64,
            extra: Default::default(),
        };
        if self.already_recorded(worktree, &state).await? {
            return Ok(recorded);
        }
        self.write_git(worktree, repo.as_ref(), &clone).await?;
        self.write_ops(worktree, &mut state, sessions).await?;
        self.write_cause_backfills(worktree, &state, sessions)
            .await?;
        if state.changed {
            self.write(
                &format!("{}/worktree", worktree.identity.worktree_id),
                &state.doc,
                [entry(to_value(&state.datum), work::Worktree::ID, "main")?].into(),
            )
            .await?;
        }
        Ok(recorded)
    }
}
