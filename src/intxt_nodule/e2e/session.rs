//! Publishing one explicit session excerpt: only the selected public turn and commit are shared,
//! the private capture stays denied, and an intxt-only reader reads the exact patch bytes.

use super::installed;
use super::record::capture_drawer;
use super::record::doc;
use super::record::first_batch;
use super::record::read_datum;
use super::*;
use crate::CommitExcerpt;
use crate::Native;
use crate::SessionExcerpt;
use crate::TurnExcerpt;
use big_blobs_core::Blob;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::reference::ReferenceDocId;
use intxt_core::client::Recorder;
use intxt_core::generic::Body;
use intxt_core::work::AgentSession;
use intxt_core::work::GitCommit;
use intxt_core::work::GitCommitEntry;
use intxt_core::work::PromptTurn;
use intxt_core::work::SessionEntry;
use intxt_core::work::Withheld;
use serde_json::json;
use service_core_rs::ClientError;

const PRIVATE_CWD: &str = "/home/private/repo";
const PRIVATE_SESSION: &str = "private-session-xyz";
const PUBLIC_SESSION: &str = "public-session-1";
const BASE: &str = "1111111111111111111111111111111111111111";
const TIP: &str = "2222222222222222222222222222222222222222";
const PATCH: &str = "diff --git a/tests/flaky.rs b/tests/flaky.rs\nindex 1111111..2222222 100644\n--- a/tests/flaky.rs\n+++ b/tests/flaky.rs\n@@ -1 +1 @@\n-let expected = 1;\n+let expected = 2;\n";

fn public_turn(turn: &PromptTurn) -> PromptTurn {
    let mut public = turn.clone();
    public.extra = Default::default();
    for message in &mut public.messages {
        message.extra = Default::default();
        message.text = message.text.replace(PRIVATE_CWD, "repo");
        message.text = message.text.replace(PRIVATE_SESSION, PUBLIC_SESSION);
    }
    for call in &mut public.tool_calls {
        call.extra = Default::default();
        call.cwd = call.cwd.as_deref().map(|_| "repo".to_owned());
        for location in &mut call.locations {
            location.extra = Default::default();
            location.path = location
                .path
                .replace(PRIVATE_CWD, "repo")
                .replace(PRIVATE_SESSION, PUBLIC_SESSION);
        }
        for diff in &mut call.diffs {
            diff.extra = Default::default();
            diff.patch = diff
                .patch
                .replace(PRIVATE_CWD, "repo")
                .replace(PRIVATE_SESSION, PUBLIC_SESSION);
        }
        call.output = call.output.as_deref().map(|output| {
            output
                .replace(PRIVATE_CWD, "repo")
                .replace(PRIVATE_SESSION, PUBLIC_SESSION)
        });
    }
    public
}

async fn recorded_session(
    node: &TestNode,
) -> (big_cabinet_core::drawer::node::DrawerId, DocId, DocId) {
    let (drawer, machine) = capture_drawer(node).await;
    let mut batch = first_batch();
    batch.session.imported.session = Some(AgentSession {
        harness: "acp".into(),
        session_id: PRIVATE_SESSION.into(),
        title: Some("Private capture title".into()),
        cwd: PRIVATE_CWD.into(),
        additional_directories: vec![],
        parent: None,
        withheld: vec![],
        extra: Default::default(),
    });
    batch.session.imported.turns.clear();
    batch.session.imported.turns.insert(
        "private-turn-a".into(),
        serde_json::from_value(json!({
            "seq": 0,
            "at": "2026-12-20T10:00:00Z",
            "stopReason": "end_turn",
            "models": [{"model": "model-1", "inputTokens": 120, "outputTokens": 8, "cachedReadTokens": 100}],
            "messages": [
                {"id": "m1", "seq": 0, "at": "2026-12-20T10:00:00Z",
                 "kind": "userMessage", "text": "Fix the flaky test in /home/private/repo"},
                {"id": "m2", "seq": 2, "at": "2026-12-20T10:00:02Z",
                 "kind": "agentMessage", "text": "The failure is in /home/private/repo/tests/flaky.rs"}
            ],
            "toolCalls": [{
                "id": "t1", "seq": 1, "title": "run the flaky test",
                "at": "2026-12-20T10:00:01Z", "endedAt": "2026-12-20T10:00:02Z",
                "name": "Bash", "input": "{\"command\":\"cargo test --test flaky\",\"timeout\":1.5,\"$id\":18446744073709551615}",
                "kind": "execute", "status": "failed", "cwd": "/home/private/repo",
                "locations": [{"path": "/home/private/repo/tests/flaky.rs", "line": 3}],
                "diffs": [{"path": "tests/flaky.rs", "patch": "@@ -1 +1 @@\n-let expected = 1;\n+let expected = 2;\n"}],
                "output": "FAIL: expected 1 got 2 at /home/private/repo/tests/flaky.rs session private-session-xyz"
            }]
        }))
        .unwrap(),
    );
    batch.session.imported.turns.insert(
        "private-turn-b".into(),
        serde_json::from_value(json!({
            "seq": 1,
            "at": "2026-12-20T10:05:00Z",
            "messages": [
                {"id": "m3", "seq": 0, "at": "2026-12-20T10:05:00Z",
                 "kind": "userMessage", "text": "SECRET CONTROL REQUEST"}
            ],
            "toolCalls": [{
                "id": "t2", "seq": 1, "title": "SECRET CONTROL TOOL",
                "kind": "execute", "status": "completed",
                "output": "SECRET CONTROL OUTPUT"
            }]
        }))
        .unwrap(),
    );
    let recorded = Recorder::new(node.caller(), drawer, machine, "session-excerpt".into())
        .record(&batch)
        .await
        .unwrap();
    let session = doc(recorded.session.as_deref().unwrap()).unwrap();
    let worktree = &recorded.worktrees["/repo"];
    let worktree_doc = doc(worktree.docs.worktree.as_deref().unwrap()).unwrap();
    (drawer, session, worktree_doc)
}

#[tokio::test]
async fn a_selected_session_excerpt_is_clean_shared_and_private_capture_stays_denied() {
    let node = installed().await;
    let (capture, private_doc, private_worktree) = recorded_session(&node).await;
    let native = Native::new(node.caller());

    let headers = native.sessions(capture).await.unwrap();
    assert_eq!(headers.len(), 1);
    assert_eq!(headers[0].doc, private_doc);
    assert_eq!(headers[0].session.session_id, PRIVATE_SESSION);
    let recorded = native.turns(capture, &private_doc).await.unwrap();
    assert_eq!(
        recorded
            .iter()
            .map(|record| record.id.as_str())
            .collect::<Vec<_>>(),
        ["private-turn-a", "private-turn-b"]
    );
    assert!(recorded[0].turn.tool_calls.iter().any(|call| {
        call.output
            .as_deref()
            .is_some_and(|text| text.contains("FAIL"))
    }));

    let (root, index) = native
        .create(super::title(), super::command("session-intxt"))
        .await
        .unwrap();
    let public_session = AgentSession {
        harness: "acp".into(),
        session_id: PUBLIC_SESSION.into(),
        title: Some("Fix the flaky test".into()),
        cwd: "repo".into(),
        additional_directories: vec![],
        parent: None,
        withheld: vec![Withheld::Turns],
        extra: Default::default(),
    };
    let turn = TurnExcerpt::new("turn-1".into(), public_turn(&recorded[0].turn)).unwrap();
    let commit: GitCommit = serde_json::from_value(json!({
        "parents": [BASE],
        "author": {"name": "Public Author", "email": "public@example.com", "at": "2026-12-20T10:06:00Z"},
        "committer": {"name": "Public Author", "email": "public@example.com", "at": "2026-12-20T10:06:00Z"},
        "message": "Fix the flaky test",
        "files": [{"path": "tests/flaky.rs", "status": "modified"}]
    }))
    .unwrap();
    let commit = CommitExcerpt::new(
        Some("example/review".into()),
        Some(BASE.into()),
        TIP.into(),
        Some(PATCH.into()),
    )
    .unwrap()
    .with_commit(TIP.into(), commit)
    .unwrap();
    let excerpt = SessionExcerpt::new(public_session, vec![turn])
        .unwrap()
        .with_commit(commit);
    assert!(matches!(
        excerpt.audit_private(&["FAIL"]),
        Err(crate::Error::Selection(_))
    ));
    assert!(
        excerpt
            .audit_private(&[PRIVATE_CWD, PRIVATE_SESSION, "SECRET CONTROL"])
            .is_ok()
    );

    let views = async || {
        node.caller()
            .call(ListDrawers { capability: None })
            .await
            .unwrap()
            .drawers
    };
    let view = views()
        .await
        .into_iter()
        .find(|row| row.drawer == root)
        .unwrap();
    let published = native
        .publish_session(&view, excerpt, super::command("publish-session"))
        .await
        .unwrap();
    let ReferenceDocId::Concrete(projection) = published.session.document() else {
        panic!("expected allocated projection");
    };
    assert_eq!(
        published.session.key(),
        &DatumKey::from_text(SessionEntry::ID, "main").unwrap()
    );
    let commit_ref = published.commit.clone().expect("commit entry published");
    assert_eq!(
        commit_ref.key(),
        &DatumKey::from_text(GitCommitEntry::ID, "main").unwrap()
    );
    assert_eq!(commit_ref.document(), published.session.document());
    assert_eq!(
        published.session.key().tag(),
        &DatumTag::new(SessionEntry::ID).unwrap()
    );

    let body: Body =
        serde_json::from_value(read_datum(&node, &index, Body::ID, "main").await).unwrap();
    assert_eq!(
        body.order,
        vec![published.session.clone(), commit_ref.clone()]
    );
    let entries = native
        .read_entries(root.drawer, &index, &body)
        .await
        .unwrap();
    assert_eq!(entries.len(), 2);
    let crate::Entry::Session(entry) = &entries[0] else {
        panic!("expected session entry");
    };
    assert_eq!(
        entry.session.key(),
        &DatumKey::from_text(AgentSession::ID, "main").unwrap()
    );
    let crate::Entry::GitRange(range) = &entries[1] else {
        panic!("expected commit range");
    };
    assert_eq!(range.repository.as_deref(), Some("example/review"));
    assert_eq!(range.base.as_deref(), Some(BASE));
    assert_eq!(range.tip, TIP);
    assert!(range.pack.is_none());
    let patch_ref = range.patch.as_ref().expect("pinned patch reference");
    assert_eq!(
        patch_ref.document(),
        &ReferenceDocId::Concrete(projection.clone())
    );

    let drawers = views().await;
    let intxt_only = node
        .caller()
        .call(MintDocCapability {
            capability: None,
            rights: Rights::USE,
            subject: None,
            scope: DocScope {
                drawers: [(
                    DocId::new(root.drawer.node().0),
                    DrawerReach::all_kinds(DrawerAccess::Read),
                )]
                .into(),
                ..DocScope::default()
            },
        })
        .await
        .unwrap()
        .capability_id;
    let projection_read = node
        .caller()
        .call(ReadDatums {
            capability: intxt_only,
            doc_id: projection.clone(),
            at: At::Current,
            datums: None,
            optimistic: false,
        })
        .await
        .unwrap();
    let serialized = serde_json::to_string(&projection_read.datums).unwrap();
    assert!(!serialized.contains(PRIVATE_CWD));
    assert!(!serialized.contains(PRIVATE_SESSION));
    assert!(!serialized.contains("SECRET CONTROL"));
    assert!(!serialized.contains("private-turn-a"));
    let accepted_key = |key: &DatumKey| -> &serde_json::Value {
        let DatumRead::Accepted { value, .. } = &projection_read.datums[key] else {
            panic!("not accepted: {:?}", projection_read.datums[key]);
        };
        value
    };
    let accepted = |tag, slot| accepted_key(&DatumKey::from_text(tag, slot).unwrap());
    assert_eq!(
        accepted(AgentSession::ID, "main")["sessionId"],
        PUBLIC_SESSION
    );
    let turn = accepted(PromptTurn::ID, "turn-1");
    assert_eq!(turn["messages"][0]["text"], "Fix the flaky test in repo");
    assert_eq!(
        turn["toolCalls"][0]["output"],
        "FAIL: expected 1 got 2 at repo/tests/flaky.rs session public-session-1"
    );
    // The input is any JSON the tool took. Kept as text it comes back byte for byte, with the
    // float, the `$` key and the integer past 2^53 that a structured value would change or refuse.
    assert_eq!(
        turn["toolCalls"][0]["input"],
        r#"{"command":"cargo test --test flaky","timeout":1.5,"$id":18446744073709551615}"#
    );
    assert_eq!(turn["models"][0]["model"], "model-1");
    assert_eq!(
        accepted(AgentSession::ID, "main")["withheld"],
        json!(["turns"])
    );
    assert_eq!(
        accepted(GitCommit::ID, TIP)["message"],
        "Fix the flaky test"
    );
    let blob_key = patch_ref.key();
    let blob: Blob = serde_json::from_value(accepted_key(blob_key).clone()).unwrap();
    assert_eq!(blob.mime, "text/x-diff");
    assert_eq!(blob.length_octets, PATCH.len() as u64);
    assert_eq!(blob.inline.as_deref(), Some(PATCH.as_bytes()));
    assert!(
        !projection_read
            .datums
            .contains_key(&DatumKey::from_text(PromptTurn::ID, "private-turn-b").unwrap())
    );

    let intxt_view = drawers.iter().find(|row| row.drawer == root).unwrap();
    assert_eq!(
        intxt_view
            .docs
            .iter()
            .filter(|row| row.kind == EntryKind::Shared)
            .map(|row| &row.doc)
            .collect::<Vec<_>>(),
        [projection]
    );
    let source = drawers
        .iter()
        .find(|row| row.drawer != root && row.docs.iter().any(|doc| &doc.doc == projection))
        .unwrap();
    assert_eq!(source.docs.len(), 1);
    assert_eq!(source.docs[0].kind, EntryKind::Owned);
    for id in [
        private_doc.clone(),
        private_worktree.clone(),
        // The capture drawer's descriptor is never reached through the intxt.
        capture_drawer_descriptor(&node, capture).await,
    ] {
        let denied = node
            .caller()
            .call(ReadDatums {
                capability: intxt_only,
                doc_id: id.clone(),
                at: At::Current,
                datums: None,
                optimistic: false,
            })
            .await;
        assert!(
            matches!(denied, Err(ClientError::Method(DocsError::Denied))),
            "{id}: {denied:?}"
        );
    }
    // The session entry points at the public agent session record in the same projection.
    assert_eq!(
        accepted(SessionEntry::ID, "main")["session"],
        big_cabinet_core::DatumReference::new(
            ReferenceDocId::Concrete(projection.clone()),
            DatumKey::from_text(AgentSession::ID, "main").unwrap(),
        )
        .to_string()
    );
    node.stop().await;
}

async fn capture_drawer_descriptor(
    node: &TestNode,
    capture: big_cabinet_core::drawer::node::DrawerId,
) -> DocId {
    let drawers = node
        .caller()
        .call(ListDrawers { capability: None })
        .await
        .unwrap()
        .drawers;
    drawers
        .into_iter()
        .find(|view| view.drawer.drawer == capture)
        .unwrap()
        .drawer
        .descriptor
}
