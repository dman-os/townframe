use crate::UNIVERSE;
use crate::client::Index;
use crate::client::IntxtError;
use crate::generic;
use crate::work;
use big_cabinet_core::datum::Bundle;
use big_cabinet_core::datum::CompiledSchema;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Stored;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::datum::reconcile_json_atomic;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumsRead;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use serde_json::json;

fn accepted(value: Value) -> DatumRead {
    DatumRead::Accepted {
        value,
        version: Default::default(),
        authors: vec![],
    }
}

fn records(order: Value) -> DatumsRead {
    let mut read = DatumsRead {
        heads: vec![],
        datums: Default::default(),
    };
    for (key, value) in [
        (
            "org.example.intxt/main",
            json!({"empty": true, "future": 42}),
        ),
        (
            "org.example.intxt.title/main",
            json!({"title":"Port the sync", "description":"Notes *in markdown*", "future": true}),
        ),
        (
            "org.example.intxt.body/main",
            json!({"order":order, "future": "yes"}),
        ),
    ] {
        read.datums.insert(key.parse().unwrap(), accepted(value));
    }
    read
}

#[test]
fn index_roundtrip() {
    let bundle = Bundle::new(&UNIVERSE, Vec::new());
    bundle.validate().unwrap();
    let lexicons = bundle.lexicons().unwrap();
    let defs = big_cabinet_core::reference::defs_lexicon();
    for order in [
        json!([]),
        json!([
            "dtxt:datum:self/org.example.intxt.work.sessionEntry/eb26ecaa",
            "dtxt:datum:self/org.example.intxt.work.worktreeEntry/0193a"
        ]),
    ] {
        let mut read = records(order.clone());
        for (key, datum) in &mut read.datums {
            let id = key.tag().to_string();
            let file = &lexicons.iter().find(|l| l.id == id).unwrap().file;
            let carried = lexicons
                .iter()
                .filter(|l| l.id != id)
                .map(|l| &l.file)
                .chain([&defs])
                .collect::<Vec<_>>();
            let schema = bundle.validate_lexicon(&id, file, &carried).unwrap();
            let DatumRead::Accepted { value, .. } = datum else {
                unreachable!()
            };
            Stored::check(&schema, value.clone()).unwrap();
            let mut doc = automerge::Automerge::new();
            reconcile_json_atomic(
                doc.transaction(),
                &schema,
                &automerge::ROOT,
                "datum".into(),
                value.clone(),
            )
            .unwrap()
            .commit();
            let restored = automerge::Automerge::load(&doc.save()).unwrap();
            let hydrated =
                hydrate_value(&restored, &automerge::ROOT, "datum".into(), &schema).unwrap();
            assert_eq!(hydrated, *value);
            *value = hydrated;
        }
        let index = Index::decode(read).unwrap();
        assert_eq!(index.title.title, "Port the sync");
        assert_eq!(
            index.title.description.as_deref(),
            Some("Notes *in markdown*")
        );
        assert_eq!(serde_json::to_value(index.title).unwrap()["future"], true);
        assert_eq!(
            serde_json::to_value(index.body).unwrap(),
            json!({"order":order,"future":"yes"})
        );
    }
}

#[test]
fn candidate_selection() {
    use crate::client::Candidates;
    use big_cabinet_core::DocId;
    use big_cabinet_core::doc::DatumEvent;
    use big_cabinet_core::doc::ObservedDatum;
    use big_cabinet_core::drawer::views::EntryKind;
    use big_cabinet_core::drawer::views::EntryState;
    use big_cabinet_core::drawer::views::ListedDoc;

    let doc = |n| DocId::new([n; 32]);
    let row = |n, kind, state| ListedDoc {
        doc: doc(n),
        kind,
        state,
    };
    let mut docs = [
        row(1, EntryKind::Owned, EntryState::Listed),
        row(2, EntryKind::Owned, EntryState::Listed),
        row(3, EntryKind::Shared, EntryState::Listed),
        row(4, EntryKind::Owned, EntryState::Delisted),
        row(5, EntryKind::Owned, EntryState::Lapsed { at: 4 }),
    ];
    let event = |n, revision, datum| DatumEvent::Datum {
        revision,
        doc_id: doc(n),
        datum_key: "org.example.intxt/main".parse().unwrap(),
        datum,
    };
    let present = |n| {
        event(
            n,
            1,
            ObservedDatum::Present {
                doc_heads: vec![],
                version: Default::default(),
            },
        )
    };
    for (first, second) in [(1, 2), (2, 1)] {
        docs.reverse();
        let mut candidates = Candidates::default();
        // The sixth row is not listed directly in this root.
        candidates.apply((3..=6).map(present));
        assert_eq!(candidates.select(&docs).unwrap(), None);
        candidates.apply([present(first)]);
        assert_eq!(candidates.select(&docs).unwrap(), Some(doc(first)));
        candidates.apply([present(second)]);
        assert!(matches!(
            candidates.select(&docs),
            Err(IntxtError::Ambiguous)
        ));
        candidates.apply([event(
            first,
            2,
            ObservedDatum::Removed {
                doc_heads: None,
                version: Default::default(),
            },
        )]);
        assert_eq!(candidates.select(&docs).unwrap(), Some(doc(second)));
        candidates.apply([DatumEvent::Leave {
            revision: 3,
            doc_id: doc(second),
        }]);
        assert_eq!(candidates.select(&docs).unwrap(), None);
    }
}

#[test]
fn incomplete_index() {
    for key in [
        "org.example.intxt/main",
        "org.example.intxt.title/main",
        "org.example.intxt.body/main",
    ] {
        for state in [
            None,
            Some(DatumRead::Absent {
                version: Default::default(),
            }),
            Some(DatumRead::Pending {
                version: Default::default(),
                reason: "waiting".into(),
                value: Some(json!({"order":[]})),
            }),
            Some(DatumRead::Rejected {
                reason: "invalid".into(),
            }),
            Some(DatumRead::Undecodable {
                version: Default::default(),
                reason: "invalid".into(),
            }),
        ] {
            let mut read = records(json!([]));
            let key = key.parse().unwrap();
            read.datums.remove(&key);
            if let Some(state) = state {
                read.datums.insert(key, state);
            }
            assert!(matches!(Index::decode(read), Err(IntxtError::Incomplete)));
        }
    }
}

fn admitted_schema(id: &str) -> CompiledSchema {
    let bundle = Bundle::new(&UNIVERSE, Vec::new());
    bundle.validate().unwrap();
    let lexicons = bundle.lexicons().unwrap();
    let lexicon = lexicons.iter().find(|lexicon| lexicon.id == id).unwrap();
    // The reference defs a datum field refers to are carried by every registration.
    let defs = big_cabinet_core::reference::defs_lexicon();
    let carried: Vec<&Value> = lexicons
        .iter()
        .filter(|other| other.id != id)
        .map(|other| &other.file)
        .chain([&defs])
        .collect();
    bundle
        .validate_lexicon(id, &lexicon.file, &carried)
        .unwrap_or_else(|error| panic!("{id}: {error}"))
}

/// The full chain for one value: typed decode and re-encode byte-identically, schema check,
/// reconcile into Automerge, save, load, hydrate, and decode again.
fn codec_round_trip<T>(value: Value)
where
    T: DatumMember + Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let original = serde_json::to_vec(&value).unwrap();
    let typed: T = serde_json::from_value(value.clone()).unwrap();
    let encoded = serde_json::to_value(&typed).unwrap();
    assert_eq!(serde_json::to_vec(&encoded).unwrap(), original, "{}", T::ID);
    let schema = admitted_schema(T::ID);
    Stored::check(&schema, value.clone()).unwrap_or_else(|error| panic!("{}: {error}", T::ID));
    let mut doc = automerge::Automerge::new();
    let transaction = doc.transaction();
    let transaction = reconcile_json_atomic(
        transaction,
        &schema,
        &automerge::ROOT,
        "datum".into(),
        value,
    )
    .unwrap();
    transaction.commit();
    let restored = automerge::Automerge::load(&doc.save()).unwrap();
    let hydrated = hydrate_value(&restored, &automerge::ROOT, "datum".into(), &schema).unwrap();
    assert_eq!(
        serde_json::to_vec(&hydrated).unwrap(),
        original,
        "{}",
        T::ID
    );
    assert_eq!(serde_json::from_value::<T>(hydrated).unwrap(), typed);
}

/// The ids a node is given, in order. A change here is a change to what intxt's cartridge
/// publishes.
#[test]
fn every_datum_declares_publishes_and_admits() {
    assert_eq!(
        UNIVERSE
            .datums
            .iter()
            .map(|datum| datum.id.as_str())
            .collect::<Vec<_>>(),
        [
            "org.example.intxt",
            "org.example.intxt.title",
            "org.example.intxt.body",
            "org.example.intxt.work.gitRepo",
            "org.example.intxt.work.gitClone",
            "org.example.intxt.work.worktree",
            "org.example.intxt.work.worktreeOp",
            "org.example.intxt.work.file",
            "org.example.intxt.work.gitCommit",
            "org.example.intxt.work.rewrite",
            "org.example.intxt.work.rewrittenFrom",
            "org.example.intxt.work.githubPull",
            "org.example.intxt.work.gitRef",
            "org.example.intxt.work.jjOperation",
            "org.example.intxt.work.jjChange",
            "org.example.intxt.work.agentSession",
            "org.example.intxt.work.promptTurn",
            "org.example.intxt.work.plan",
            "org.example.intxt.work.repoEntry",
            "org.example.intxt.commits",
            "org.example.intxt.work.worktreeEntry",
            "org.example.intxt.work.sessionEntry",
            "org.example.intxt.work.githubPullEntry",
            "org.example.intxt.work.gitCommitEntry",
            "org.example.intxt.work.gitCommitResult",
            "org.example.intxt.work.jjChangeEntry",
            "org.example.intxt.work.gitRefEntry",
        ]
    );
    for datum in &UNIVERSE.datums {
        admitted_schema(&datum.id);
    }
}

/// The work-capture ADR's examples are what an agent writes by hand, so each must pass the whole
/// chain as written.
#[test]
fn the_work_examples_are_valid_datums() {
    codec_round_trip::<generic::Intxt>(json!({"empty": true}));
    codec_round_trip::<generic::Title>(json!({
        "title": "Datum references move to dtxt:",
        "description": "Rewrites `reference.rs`."
    }));
    codec_round_trip::<generic::Body>(json!({"order": [
        "dtxt:datum:self/org.example.intxt.work.sessionEntry/eb26ecaa",
        "dtxt:datum:self/org.example.intxt.work.worktreeEntry/0193a"
    ]}));
    codec_round_trip::<work::GitRepo>(json!({
        "roots": ["a1b2"],
        "remotes": ["git@github.com:dman-os/townframe.git"]
    }));
    codec_round_trip::<work::GitClone>(json!({
        "repo": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.gitRepo/0193b",
        "machine": "dtxt:actor:z11111111111111111111111111111111",
        "path": "/run/media/p3N/townframe-p3N-3/.git",
        "vcs": ["git", "jj"]
    }));
    codec_round_trip::<work::Worktree>(json!({
        "clone": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.gitClone/0193c",
        "id": "0193a",
        "path": "/run/media/p3N/townframe-p3N-3",
        "opLogs": [{"doc": "zOps0", "from": 0}, {"doc": "zOps1", "from": 256}]
    }));
    codec_round_trip::<work::WorktreeOp>(json!({
        "at": "2026-11-10T21:04:11Z",
        "kind": "edit",
        "cause": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.promptTurn/t41#toolCalls/%7B%22id%22:%22toolu_01%22%7D",
        "files": {"src/big_cabinet_core/reference.rs": "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"},
        "deleted": ["src/old.rs"]
    }));
    codec_round_trip::<work::WorktreeOp>(json!({
        "at": "2026-11-10T21:05:00Z",
        "kind": "amend",
        "files": {},
        "git": {"head": "4c1f", "ref": "refs/heads/feat/intxt", "from": "77b2", "to": "4c1f",
                "reflog": "commit (amend): refactor(reference): dtxt scheme"},
        "jj": {"operation": "e1f0", "change": "kxqoltvm"}
    }));
    codec_round_trip::<work::File>(
        json!({"worktree": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.worktree/main"}),
    );
    codec_round_trip::<work::GitCommit>(json!({
        "parents": ["9a0e"],
        "changeId": "kxqoltvm",
        "author": {"name": "dman-os", "email": "dman-os@example.org", "at": "2026-11-10T21:04:11Z"},
        "committer": {"name": "dman-os", "email": "dman-os@example.org", "at": "2026-11-10T21:04:11Z"},
        "message": "refactor(reference): dtxt scheme",
        "files": [
            {"path": "src/big_cabinet_core/reference.rs", "status": "modified"},
            {"path": "src/url.rs", "status": "renamed", "oldPath": "src/uri.rs"}
        ],
        "patchId": "3f9a1c0de4b2"
    }));
    codec_round_trip::<work::GithubPull>(json!({
        "title": "Splits the reference parser", "body": "Intxt: dtxt:doc:z1",
        "state": "merged", "head": "feat/refs", "base": "main",
        "headSha": "4c1f0a", "baseSha": "9a0e11",
        "updatedAt": "2026-11-17T10:00:00Z", "url": "https://github.com/o/r/pull/12"
    }));
    codec_round_trip::<work::GithubPull>(json!({
        "title": "t", "body": "", "state": "draft", "head": "h", "base": "b",
        "headSha": "1", "baseSha": "2", "updatedAt": "2026-11-17T10:00:00Z", "url": "u",
        "reviewDecision": "approved"
    }));
    codec_round_trip::<work::Rewrite>(json!({"successor": "4c1f0a", "how": "patchId"}));
    codec_round_trip::<work::Rewrite>(json!({"successor": "4c1f0a", "how": "hook"}));
    codec_round_trip::<work::RewrittenFrom>(json!({"predecessor": "9a0e11", "how": "patchId"}));
    codec_round_trip::<work::GitRef>(json!({"target": "4c1f", "base": "9a0e"}));
    codec_round_trip::<work::JjOperation>(json!({
        "parents": ["d00d"],
        "description": "snapshot working copy",
        "at": "2026-11-10T21:04:11Z",
        "heads": ["4c1f"],
        "bookmarks": {"feat/intxt": "4c1f"}
    }));
    codec_round_trip::<work::JjChange>(json!({"commits": ["77b2", "4c1f"]}));
    codec_round_trip::<work::AgentSession>(json!({
        "harness": "claude-code",
        "sessionId": "eb26ecaa",
        "title": "intxt design",
        "cwd": "/run/media/p3N/townframe-p3N-3",
        "withheld": ["turns", "aPartNamedLater"],
        "parent": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.agentSession/main"
    }));
    codec_round_trip::<work::PromptTurn>(json!({
        "seq": 41,
        "at": "2026-11-10T21:04:00Z",
        "endedAt": "2026-11-10T21:05:00Z",
        "parentTurn": "t40",
        "stopReason": "end_turn",
        "models": [{
            "model": "model-1", "inputTokens": 120, "outputTokens": 8,
            "cachedReadTokens": 100, "cachedWriteTokens": 20, "thoughtTokens": 3
        }],
        "withheld": ["parentTurn"],
        "messages": [
            {"id": "m1", "seq": 0, "at": "2026-11-10T21:04:00Z", "kind": "userMessage", "text": "Rename the scheme."},
            {"id": "m2", "seq": 2, "at": "2026-11-10T21:04:30Z", "kind": "agentMessage", "text": "Done."},
            {"id": "m3", "seq": 3, "at": "2026-11-10T21:04:31Z", "kind": "intent", "text": "Check it."}
        ],
        "toolCalls": [{
            "id": "toolu_01", "seq": 1, "title": "Edit reference.rs", "kind": "edit", "status": "completed",
            "cwd": "/run/media/p3N/townframe-p3N-3/src",
            "locations": [{"path": "/run/media/p3N/townframe-p3N-3/src/reference.rs", "line": 120}],
            "at": "2026-11-10T21:04:10Z", "endedAt": "2026-11-10T21:04:12Z",
            "name": "Edit", "input": "{\"replace_all\":false}",
            "diffs": [{"path": "src/reference.rs", "patch": "@@ -120 +120 @@\n-a\n+b\n", "linesUnknown": true}],
            "output": "updated",
            "withheld": ["diffs"]
        }]
    }));
    codec_round_trip::<work::Plan>(json!({"entries": [
        {"content": "Rewrite reference.rs", "priority": "high", "status": "completed"}
    ]}));
    codec_round_trip::<work::RepoEntry>(
        json!({"repo": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.gitRepo/0193b"}),
    );
    codec_round_trip::<work::WorktreeEntry>(
        json!({"worktree": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.worktree/main"}),
    );
    codec_round_trip::<work::SessionEntry>(
        json!({"session": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.agentSession/main"}),
    );
    codec_round_trip::<work::GitCommitEntry>(json!({
        "tip": "org.example.intxt.work.gitCommit/4c1f0a",
        "base": "org.example.intxt.work.gitCommit/9a0e11",
        "pack": "dtxt:datum:z11111111111111111111111111111111/org.example.daybook.blob/af1349b9f5f9a1a6a0404dea36dcc949"
    }));
    // A range that reaches the root has no base.
    codec_round_trip::<work::GitCommitEntry>(json!({
        "tip": "org.example.intxt.work.gitCommit/4c1f0a",
        "pack": "dtxt:datum:z11111111111111111111111111111111/org.example.daybook.blob/af1349b9f5f9a1a6a0404dea36dcc949"
    }));
    // The patch is optional: an entry written before it existed decodes without one.
    codec_round_trip::<work::GitCommitEntry>(json!({
        "tip": "org.example.intxt.work.gitCommit/4c1f0a",
        "base": "org.example.intxt.work.gitCommit/9a0e11",
        "pack": "dtxt:datum:z11111111111111111111111111111111/org.example.daybook.blob/af1349b9f5f9a1a6a0404dea36dcc949",
        "patch": "dtxt:datum:z11111111111111111111111111111111/org.example.daybook.blob/7b0c22d1e0b94f34a2d6e3a1c9f58e10"
    }));
    let old: work::GitCommitEntry = serde_json::from_value(json!({
        "tip": "org.example.intxt.work.gitCommit/4c1f0a",
        "pack": "dtxt:datum:z11111111111111111111111111111111/org.example.daybook.blob/af1349b9f5f9a1a6a0404dea36dcc949"
    }))
    .unwrap();
    assert_eq!(old.patch, None);
    assert!(old.pack.is_some());
    codec_round_trip::<work::GitCommitEntry>(json!({
        "repository": "example/review", "base": "9a0e11", "tip": "4c1f0a",
        "futureMetadata": true,
    }));
    codec_round_trip::<work::GitCommitResult>(json!({
        "text": "reviewed", "revision": {
            "ref": "dtxt:datum:self/org.example.intxt.work.gitCommitEntry/main",
            "heads": ["z11111111111111111111111111111111"]
        },
        "futureMetadata": true,
    }));
    codec_round_trip::<work::JjChangeEntry>(json!({
        "pack": "dtxt:datum:z11111111111111111111111111111111/org.example.daybook.blob/af1349b9f5f9a1a6a0404dea36dcc949",
        "patch": "dtxt:datum:z11111111111111111111111111111111/org.example.daybook.blob/7b0c22d1e0b94f34a2d6e3a1c9f58e10"
    }));
    codec_round_trip::<work::JjChangeEntry>(
        json!({"pack": "dtxt:datum:z11111111111111111111111111111111/org.example.daybook.blob/af1349b9f5f9a1a6a0404dea36dcc949"}),
    );
    codec_round_trip::<work::Commits>(json!({
        "writer": "019a0000-0000-7000-8000-000000000000",
        "note": "carried"
    }));
    codec_round_trip::<work::GithubPullEntry>(json!({
        "pull": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.githubPull/o/r/12",
        "note": "carried"
    }));
    codec_round_trip::<work::GitRefEntry>(json!({
        "ref": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.gitRef/0193c/refs/heads/feat/refs",
        "base": "org.example.intxt.work.gitCommit/9a0e11"
    }));
}

/// A newer writer's fields and vocabulary values survive a read and a write by this version.
#[test]
fn future_fields_and_vocabulary_values_are_carried() {
    codec_round_trip::<work::WorktreeOp>(json!({
        "at": "2026-11-10T21:04:11Z",
        "kind": "stash",
        "files": {},
        "watcher": {"source": "inotify"}
    }));
    codec_round_trip::<work::PromptTurn>(json!({
        "seq": 0,
        "at": "2026-11-10T21:04:00Z",
        "stopReason": "context_overflow",
        "messages": [{"id": "m", "seq": 0, "at": "2026-11-10T21:04:00Z", "kind": "hookOutput", "text": ""}],
        "toolCalls": [{"id": "t", "seq": 1, "title": "x", "kind": "browse", "status": "queued"}],
        "usage": {"inputTokens": 12}
    }));
    codec_round_trip::<work::GitClone>(json!({
        "repo": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.gitRepo/r", "machine": "dtxt:actor:z11111111111111111111111111111111/recorders/git", "path": "p", "vcs": ["pijul"]
    }));
    let hooked: work::Rewrite =
        serde_json::from_value(json!({"successor": "4c1f0a", "how": "hook"})).unwrap();
    assert_eq!(hooked.how, work::RewriteHow::Hook);
    let rewrite: work::Rewrite =
        serde_json::from_value(json!({"successor": "4c1f0a", "how": "jjChange"})).unwrap();
    assert_eq!(rewrite.how, work::RewriteHow::Unknown("jjChange".into()));
    let pull: work::GithubPull = serde_json::from_value(json!({
        "title": "t", "body": "", "state": "draft", "head": "h", "base": "b",
        "headSha": "1", "baseSha": "2", "updatedAt": "2026-11-17T10:00:00Z", "url": "u"
    }))
    .unwrap();
    assert_eq!(pull.state, work::PullState::Unknown("draft".into()));
}
