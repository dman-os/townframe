//! Publish an explicitly supplied, clean session excerpt and optional commit patch. The private
//! capture document is never an input here: the caller reads what it needs privately, remaps or
//! removes local identifiers, and supplies only the resulting public values.

use super::*;
use big_blobs_core::Blob;
use big_blobs_core::BlobId;
use big_cabinet_core::DatumReference;
use big_cabinet_core::datum::Extra;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::reference::ReferenceDocId;
use intxt_core::work::AgentSession;
use intxt_core::work::GitCommit;
use intxt_core::work::GitCommitEntry;
use intxt_core::work::PromptTurn;
use intxt_core::work::SessionEntry;
use intxt_core::work::Withheld;
use std::path::Component;
use std::path::Path;

/// The largest public tool input, output or diff a single excerpt accepts, so a selection stays bounded and is
/// refused rather than silently truncated.
pub const MAX_EXCERPT_TEXT_OCTETS: usize = 512 * 1024;

/// One explicitly selected turn for a public session excerpt.
pub struct TurnExcerpt {
    id: String,
    turn: PromptTurn,
}

impl TurnExcerpt {
    /// Validate one public turn. Unknown extension fields, reference-bearing fields and absolute
    /// local paths are refused rather than stripped here.
    pub fn new(id: String, turn: PromptTurn) -> Result<Self, Error> {
        let excerpt = Self { id, turn };
        validate_turn(&excerpt)?;
        Ok(excerpt)
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn turn(&self) -> &PromptTurn {
        &self.turn
    }
}

/// The clean public session header, turns and optional commit range to publish together.
pub struct SessionExcerpt {
    session: AgentSession,
    turns: Vec<TurnExcerpt>,
    commit: Option<CommitExcerpt>,
}

impl SessionExcerpt {
    /// Build a validated session excerpt from already public, remapped values.
    pub fn new(session: AgentSession, turns: Vec<TurnExcerpt>) -> Result<Self, Error> {
        let excerpt = Self {
            session,
            turns,
            commit: None,
        };
        validate_excerpt(&excerpt)?;
        Ok(excerpt)
    }

    /// Attach one explicitly supplied commit range and its bounded patch.
    pub fn with_commit(mut self, commit: CommitExcerpt) -> Self {
        self.commit = Some(commit);
        self
    }

    /// Audit the exact records this excerpt would publish before the first shared write. Any
    /// private marker still present in a serialized value refuses the publication.
    pub fn audit_private(&self, markers: &[&str]) -> Result<(), Error> {
        validate_excerpt(self)?;
        let mut values = Vec::new();
        values.push(serde_json::to_value(&self.session).expect("session serializes"));
        for turn in &self.turns {
            values.push(serde_json::to_value(&turn.id).expect("id serializes"));
            values.push(serde_json::to_value(&turn.turn).expect("turn serializes"));
        }
        if let Some(commit) = &self.commit {
            values.push(serde_json::to_value(commit.repository.as_deref()).expect("label"));
            values.push(serde_json::to_value(commit.base.as_deref()).expect("base"));
            values.push(serde_json::to_value(&commit.tip).expect("tip"));
            values.push(serde_json::to_value(commit.patch.as_deref()).expect("patch"));
            for (sha, metadata) in &commit.commits {
                values.push(serde_json::to_value(sha).expect("sha"));
                values.push(serde_json::to_value(metadata).expect("commit metadata"));
            }
        }
        let serialized = serde_json::to_string(&values).expect("values serialize");
        if markers
            .iter()
            .any(|marker| !marker.is_empty() && serialized.contains(marker))
        {
            return Err(selection(
                "the clean excerpt still contains a private local marker; remap or redact it before publishing",
            ));
        }
        Ok(())
    }
}

/// One commit range's public entry, patch bytes and selected commit metadata.
pub struct CommitExcerpt {
    repository: Option<String>,
    base: Option<String>,
    tip: String,
    patch: Option<String>,
    commits: Vec<(String, GitCommit)>,
}

impl CommitExcerpt {
    /// The range and its optional unified patch. Commit metadata is added with [`Self::with_commit`].
    pub fn new(
        repository: Option<String>,
        base: Option<String>,
        tip: String,
        patch: Option<String>,
    ) -> Result<Self, Error> {
        let excerpt = Self {
            repository,
            base,
            tip,
            patch,
            commits: Vec::new(),
        };
        validate_commit(&excerpt)?;
        Ok(excerpt)
    }

    /// Add one commit's sanitized metadata keyed by its full object ID.
    pub fn with_commit(mut self, sha: String, commit: GitCommit) -> Result<Self, Error> {
        self.commits.push((sha, commit));
        validate_commit(&self)?;
        Ok(self)
    }
}

/// The published clean projection's occurrences: its session entry and optional commit entry.
#[derive(Debug, Clone)]
pub struct SessionAssociation {
    pub session: DatumReference,
    pub commit: Option<DatumReference>,
    pub source: DrawerId,
}

fn selection(reason: impl Into<String>) -> Error {
    Error::Selection(reason.into())
}

fn check_extra(extra: &Extra, what: &str) -> Result<(), Error> {
    if extra.is_empty() {
        Ok(())
    } else {
        Err(selection(format!(
            "{what} carries extension fields that cannot be published as a clean excerpt"
        )))
    }
}

fn check_identifier(value: &str, what: &str) -> Result<(), Error> {
    if value.is_empty() || value.chars().any(char::is_control) {
        return Err(selection(format!(
            "{what} must be a non-empty identifier without control characters"
        )));
    }
    Ok(())
}

fn check_public_path(value: &str, what: &str) -> Result<(), Error> {
    let path = Path::new(value);
    let safe = !value.is_empty()
        && !value.contains('\\')
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(_) | Component::CurDir))
        && path
            .components()
            .any(|component| matches!(component, Component::Normal(_)));
    if !safe {
        return Err(selection(format!(
            "{what} must be a relative public path without `..`, a root or a drive: {value:?}"
        )));
    }
    Ok(())
}

fn check_oid(value: &str, what: &str) -> Result<(), Error> {
    if !matches!(value.len(), 40 | 64)
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(selection(format!(
            "{what} must be a full lowercase hexadecimal object ID"
        )));
    }
    Ok(())
}

fn check_bound(value: &str, what: &str) -> Result<(), Error> {
    if value.len() > MAX_EXCERPT_TEXT_OCTETS {
        return Err(selection(format!(
            "{what} is over {MAX_EXCERPT_TEXT_OCTETS} octets; select a smaller result or diff"
        )));
    }
    Ok(())
}

/// Refuse a record that says a part of it was withheld and still carries that part, or that names
/// a part it cannot have: `parts` are the ones it can, with whether each is empty.
fn check_withheld(
    withheld: &[Withheld],
    parts: &[(Withheld, bool)],
    what: &str,
) -> Result<(), Error> {
    for part in withheld {
        match parts.iter().find(|(name, _)| name == part) {
            Some((_, true)) => {}
            Some((_, false)) => {
                return Err(selection(format!(
                    "{what} marks its {part:?} withheld and still carries it"
                )));
            }
            None => {
                return Err(selection(format!(
                    "{what} has no {part:?} that could be withheld"
                )));
            }
        }
    }
    Ok(())
}

fn validate_turn(turn: &TurnExcerpt) -> Result<(), Error> {
    DatumKey::from_text(PromptTurn::ID, &turn.id)
        .map_err(|error| selection(format!("invalid public turn id {:?}: {error}", turn.id)))?;
    let value = &turn.turn;
    check_extra(&value.extra, "a prompt turn")?;
    check_withheld(
        &value.withheld,
        &[(Withheld::ParentTurn, value.parent_turn.is_none())],
        "a prompt turn",
    )?;
    for used in &value.models {
        if let Some(model) = &used.model {
            check_identifier(model, "a model name")?;
        }
        check_extra(&used.extra, "a model's use")?;
    }
    for message in &value.messages {
        check_identifier(&message.id, "a message id")?;
        check_extra(&message.extra, "a message")?;
    }
    for call in &value.tool_calls {
        check_identifier(&call.id, "a tool call id")?;
        check_extra(&call.extra, "a tool call")?;
        check_withheld(
            &call.withheld,
            &[
                // The title is required: a withheld one is replaced, not left empty.
                (Withheld::Title, true),
                (Withheld::Input, call.input.is_none()),
                (Withheld::Output, call.output.is_none()),
                (Withheld::Diffs, call.diffs.is_empty()),
            ],
            "a tool call",
        )?;
        if let Some(name) = &call.name {
            check_identifier(name, "a tool name")?;
        }
        if let Some(input) = &call.input {
            check_bound(input, "a tool input")?;
            if let Err(error) = serde_json::from_str::<serde::de::IgnoredAny>(input) {
                return Err(selection(format!(
                    "the input of tool call {:?} is not JSON: {error}",
                    call.id
                )));
            }
        }
        if let Some(cwd) = &call.cwd {
            check_public_path(cwd, "a tool call cwd")?;
        }
        for location in &call.locations {
            check_public_path(&location.path, "a tool location")?;
            check_extra(&location.extra, "a tool location")?;
        }
        for diff in &call.diffs {
            check_public_path(&diff.path, "a tool diff path")?;
            check_bound(&diff.patch, "a tool diff")?;
            check_extra(&diff.extra, "a tool diff")?;
        }
        if let Some(output) = &call.output {
            check_bound(output, "a tool output")?;
        }
    }
    Ok(())
}

fn validate_excerpt(excerpt: &SessionExcerpt) -> Result<(), Error> {
    let session = &excerpt.session;
    check_identifier(&session.harness, "a harness name")?;
    check_identifier(&session.session_id, "a public session id")?;
    check_public_path(&session.cwd, "the public working directory")?;
    for directory in &session.additional_directories {
        check_public_path(directory, "an additional directory")?;
    }
    if session.parent.is_some() {
        return Err(selection(
            "a public session excerpt carries no parent reference",
        ));
    }
    check_extra(&session.extra, "an agent session")?;
    check_withheld(
        &session.withheld,
        &[(Withheld::Turns, true), (Withheld::Parent, true)],
        "an agent session",
    )?;
    let mut ids = BTreeMap::new();
    for turn in &excerpt.turns {
        validate_turn(turn)?;
        if ids.insert(turn.id.as_str(), ()).is_some() {
            return Err(selection(format!("duplicate public turn id {:?}", turn.id)));
        }
    }
    for turn in &excerpt.turns {
        if let Some(parent) = &turn.turn.parent_turn
            && !ids.contains_key(parent.as_str())
        {
            return Err(selection(format!(
                "turn {:?} names parent {:?} which is not in the excerpt; drop the parent or select it",
                turn.id, parent
            )));
        }
    }
    if let Some(commit) = &excerpt.commit {
        validate_commit(commit)?;
    }
    Ok(())
}

fn validate_commit_ident(ident: &intxt_core::work::GitIdent, what: &str) -> Result<(), Error> {
    check_extra(&ident.extra, what)?;
    Ok(())
}

fn validate_commit(commit: &CommitExcerpt) -> Result<(), Error> {
    if let Some(repository) = &commit.repository
        && (repository.trim().is_empty() || repository.chars().any(char::is_control))
    {
        return Err(selection(
            "a public repository label must be non-empty without control characters",
        ));
    }
    check_oid(&commit.tip, "the commit tip")?;
    if let Some(base) = &commit.base {
        check_oid(base, "the commit base")?;
        if base == &commit.tip {
            return Err(selection(
                "the commit base and tip must be different commits",
            ));
        }
    }
    if let Some(patch) = &commit.patch {
        check_bound(patch, "the commit patch")?;
    }
    let mut seen = BTreeMap::new();
    for (sha, value) in &commit.commits {
        check_oid(sha, "a commit metadata key")?;
        if seen.insert(sha.as_str(), ()).is_some() {
            return Err(selection(format!("duplicate commit metadata for {sha}")));
        }
        check_extra(&value.extra, "a commit")?;
        validate_commit_ident(&value.author, "a commit author")?;
        validate_commit_ident(&value.committer, "a commit committer")?;
        for file in &value.files {
            check_public_path(&file.path, "a commit file path")?;
            if let Some(old) = &file.old_path {
                check_public_path(old, "a previous commit file path")?;
            }
            check_extra(&file.extra, "a commit file")?;
        }
    }
    if !commit.commits.is_empty() && !seen.contains_key(commit.tip.as_str()) {
        return Err(selection(
            "commit metadata supplied with a range must include the tip",
        ));
    }
    Ok(())
}

fn record_key<T: DatumMember>() -> DatumKey {
    DatumKey::from_text(T::ID, "main").expect("a valid record key")
}

fn commands(command: &CommandId, what: &str) -> CommandId {
    CommandId::try_from(format!(
        "intxt-session-{what}-{}",
        blake3::hash(command.as_str().as_bytes()).to_hex()
    ))
    .expect("a short digest is a command id")
}

/// The records of one clean projection document and the ordered Body entries pointing at them.
fn projection_records(
    excerpt: &SessionExcerpt,
    doc: &DocId,
) -> (BTreeMap<DatumKey, Value>, Vec<DatumReference>) {
    let reference = |key| DatumReference::new(ReferenceDocId::Concrete(doc.clone()), key);
    let mut set: BTreeMap<DatumKey, Value> = BTreeMap::new();
    set.insert(
        record_key::<AgentSession>(),
        serde_json::to_value(&excerpt.session).expect("session serializes"),
    );
    for turn in &excerpt.turns {
        let key = DatumKey::from_text(PromptTurn::ID, &turn.id)
            .expect("the excerpt validated its turn IDs");
        set.insert(
            key,
            serde_json::to_value(&turn.turn).expect("turn serializes"),
        );
    }
    let session_entry = reference(record_key::<SessionEntry>());
    set.insert(
        record_key::<SessionEntry>(),
        serde_json::to_value(SessionEntry {
            session: reference(record_key::<AgentSession>()),
            extra: Default::default(),
        })
        .expect("session entry serializes"),
    );
    let mut entries = vec![session_entry];
    if let Some(commit) = &excerpt.commit {
        let patch = commit.patch.as_ref().map(|text| {
            let bytes = text.as_bytes();
            let digest = BlobId::new(*blake3::hash(bytes).as_bytes()).digest_str();
            let key =
                DatumKey::from_text(Blob::ID, &digest).expect("a blob digest is a datum slot");
            let blob = Blob {
                mime: "text/x-diff".into(),
                length_octets: text.len() as u64,
                digest,
                inline: Some(bytes.to_vec()),
                urls: None,
                extra: Default::default(),
            };
            set.insert(
                key.clone(),
                serde_json::to_value(blob).expect("blob serializes"),
            );
            reference(key)
        });
        for (sha, metadata) in &commit.commits {
            let key = DatumKey::from_text(GitCommit::ID, sha)
                .expect("a commit metadata key validated its SHA");
            set.insert(
                key,
                serde_json::to_value(metadata).expect("commit metadata serializes"),
            );
        }
        let entry = GitCommitEntry {
            repository: commit.repository.clone(),
            base: commit.base.clone(),
            tip: commit.tip.clone(),
            pack: None,
            patch,
            extra: Default::default(),
        };
        let key = record_key::<GitCommitEntry>();
        set.insert(
            key.clone(),
            serde_json::to_value(entry).expect("commit entry serializes"),
        );
        entries.push(reference(key));
    }
    (set, entries)
}

impl<H: HttpTransport + Clone> Native<H> {
    /// Publish one validated clean session excerpt into a fresh, separately owned projection
    /// document, share that document into `root`, and append its ordered entry references to the
    /// intxt's Body. No private capture record is read or copied here.
    pub async fn publish_session(
        &self,
        root: &DrawerView,
        excerpt: SessionExcerpt,
        command: CommandId,
    ) -> Result<SessionAssociation, Error> {
        validate_excerpt(&excerpt)?;
        if self.records(&UNIVERSE).await?.1 != Some(true) {
            return Err(Error::NotInstalled);
        }
        let client = self.client();
        let read_cap = self
            .association_reader(root.drawer.drawer, [Intxt::ID, Title::ID, Body::ID])
            .await?;
        let Some((index_doc, _)) = Caller::new(self.0.clone(), read_cap).open(root).await? else {
            return Err(IntxtError::Incomplete.into());
        };
        let body_key = record_key::<Body>();
        let mut read = client
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability: read_cap,
                    doc_id: index_doc.clone(),
                    at: At::Current,
                    datums: Some([body_key.clone(), record_key::<Intxt>()].into()),
                    optimistic: false,
                },
            )
            .await?;
        if !matches!(
            read.datums.get(&record_key::<Intxt>()),
            Some(DatumRead::Accepted { .. })
        ) {
            return Err(IntxtError::Incomplete.into());
        }
        let Some(DatumRead::Accepted { value, .. }) = read.datums.remove(&body_key) else {
            return Err(IntxtError::Incomplete.into());
        };
        let mut body: Body = serde_json::from_value(value)
            .map_err(|error| IntxtError::Invalid(error.to_string()))?;

        // A fresh owner and document: older source heads never contain any private capture, and
        // sharing this document later cannot disclose the private drawer it lives in.
        let source = client
            .call(
                RequestContext::root(),
                CreateDrawer {
                    capability: None,
                    accepts: None,
                },
            )
            .await
            .map_err(Error::allocation)?;
        let placement = self.put(&source, None).await?;
        if !placement.listed || placement.kind != EntryKind::Owned {
            return Err(Error::NotListed);
        }
        let doc = placement.doc;
        let (set, mut entries) = projection_records(&excerpt, &doc);
        let kinds = DatumKinds::Only(set.keys().map(|key| key.tag().clone()).collect());
        let writer = self
            .association_scope(DocScope {
                write: [(doc.clone(), kinds)].into(),
                ..DocScope::default()
            })
            .await?;
        self.association_write(WriteDatums {
            capability: writer,
            command: Some(commands(&command, "excerpt")),
            drawer: source.drawer,
            doc_id: doc.clone(),
            mode: WriteMode::AtCurrent,
            set,
            remove: Default::default(),
        })
        .await?;
        let supplied = self.put(&root.drawer, Some(doc)).await?;
        if !supplied.listed || supplied.kind != EntryKind::Shared {
            return Err(Error::NotSupplied);
        }
        body.order.extend(entries.iter().cloned());
        let writer = self.association_writer(&index_doc, [Body::ID]).await?;
        self.association_write(WriteDatums {
            capability: writer,
            command: Some(command),
            drawer: root.drawer.drawer,
            doc_id: index_doc,
            mode: WriteMode::IfDocUnchanged { heads: read.heads },
            set: [(
                body_key,
                serde_json::to_value(body).expect("Body serializes"),
            )]
            .into(),
            remove: Default::default(),
        })
        .await?;
        Ok(SessionAssociation {
            session: entries.remove(0),
            commit: entries.into_iter().next(),
            source: source.drawer,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use intxt_core::work::Message;
    use intxt_core::work::MessageKind;
    use jiff::Timestamp;

    fn at() -> Timestamp {
        "2026-12-20T10:00:00Z".parse().unwrap()
    }

    fn session() -> AgentSession {
        AgentSession {
            harness: "acp".into(),
            session_id: "public-1".into(),
            title: Some("Review".into()),
            cwd: "repo".into(),
            additional_directories: vec![],
            parent: None,
            withheld: vec![],
            extra: Default::default(),
        }
    }

    fn call(path: &str) -> intxt_core::work::ToolCall {
        serde_json::from_value(serde_json::json!({
            "id": "t1", "seq": 1, "title": "read", "kind": "read", "status": "completed",
            "cwd": path,
        }))
        .unwrap()
    }

    fn try_turn(id: &str, path: &str) -> Result<TurnExcerpt, Error> {
        TurnExcerpt::new(
            id.into(),
            PromptTurn {
                seq: 0,
                at: at(),
                ended_at: None,
                parent_turn: None,
                stop_reason: None,
                models: vec![],
                messages: vec![Message {
                    id: "m1".into(),
                    seq: 0,
                    at: at(),
                    kind: MessageKind::UserMessage,
                    text: "change it".into(),
                    extra: Default::default(),
                }],
                tool_calls: vec![call(path)],
                withheld: vec![],
                extra: Default::default(),
            },
        )
    }

    fn turn(id: &str, path: &str) -> TurnExcerpt {
        try_turn(id, path).unwrap()
    }

    #[test]
    fn a_public_excerpt_refuses_absolute_paths_and_extension_fields() {
        assert!(matches!(
            try_turn("turn-1", "/home/private"),
            Err(Error::Selection(_))
        ));
        let mut s = session();
        s.extra
            .insert("private".into(), serde_json::json!("/home/private"));
        assert!(SessionExcerpt::new(s, vec![turn("turn-1", "repo")]).is_err());
        assert!(try_turn("turn-1", "../escape").is_err());
        assert!(SessionExcerpt::new(session(), vec![turn("turn-1", "repo")]).is_ok());
        let mut parent = turn("turn-2", "repo");
        parent.turn.parent_turn = Some("turn-1".into());
        assert!(SessionExcerpt::new(session(), vec![turn("turn-1", "repo"), parent]).is_ok());
        let mut missing = turn("turn-2", "repo");
        missing.turn.parent_turn = Some("turn-1".into());
        assert!(SessionExcerpt::new(session(), vec![missing]).is_err());
    }

    #[test]
    fn a_withheld_marker_must_name_a_part_the_record_has_and_left_empty() {
        let with = |change: &dyn Fn(&mut PromptTurn)| {
            let mut turn = turn("turn-1", "repo").turn;
            change(&mut turn);
            TurnExcerpt::new("turn-1".into(), turn).map(drop)
        };
        let refusal = |change: &dyn Fn(&mut PromptTurn)| match with(change) {
            Err(Error::Selection(reason)) => reason,
            other => panic!("expected a refusal, got {other:?}"),
        };
        with(&|turn| {
            turn.withheld = vec![Withheld::ParentTurn];
            turn.tool_calls[0].withheld = vec![Withheld::Input, Withheld::Output, Withheld::Diffs];
        })
        .unwrap();
        let carried = refusal(&|turn| {
            turn.tool_calls[0].withheld = vec![Withheld::Input];
            turn.tool_calls[0].input = Some("{}".into());
        });
        assert!(carried.contains("still carries it"), "{carried}");
        let foreign = refusal(&|turn| turn.withheld = vec![Withheld::Output]);
        assert!(foreign.contains("no Output"), "{foreign}");
        let text = refusal(&|turn| turn.tool_calls[0].input = Some("cargo test".into()));
        assert!(text.contains("is not JSON"), "{text}");
    }

    #[test]
    fn oversized_output_and_patch_are_refused_not_truncated() {
        let mut oversized_output = try_turn("turn-1", "repo").unwrap();
        oversized_output.turn.tool_calls[0].output = Some("x".repeat(MAX_EXCERPT_TEXT_OCTETS + 1));
        let Err(Error::Selection(message)) =
            TurnExcerpt::new("turn-1".into(), oversized_output.turn)
        else {
            panic!("an oversized output must be refused");
        };
        assert!(message.contains("over"), "{message}");

        let oversized_patch = CommitExcerpt::new(
            Some("repo".into()),
            None,
            "a".repeat(40),
            Some("x".repeat(MAX_EXCERPT_TEXT_OCTETS + 1)),
        );
        let Err(Error::Selection(message)) = oversized_patch else {
            panic!("an oversized commit patch must be refused");
        };
        assert!(message.contains("over"), "{message}");
    }
}
