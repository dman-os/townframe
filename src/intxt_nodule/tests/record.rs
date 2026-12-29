//! The recorder against a real node: a batch becomes the work datums in the capture drawer, a
//! replay of the same batch writes nothing new, and a continuation appends to the op log.

use big_cabinet_core::ActorUrl;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::ResolveActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DrawerHandle;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::DrawerView;
use big_ndk_testing::TestNode;
use intxt_core::capture::Batch;
use intxt_core::client::Recorder;
use intxt_core::work;
use serde_json::Value;
use serde_json::json;

use super::descriptor_of;
use super::installed;

mod association;
mod projection;
mod selection;

/// Known document IDs for access-denial probes; each contains real admitted private records.
async fn captured_private_ids(node: &TestNode) -> [DocId; 5] {
    let (capture, machine) = capture_drawer(node).await;
    let originals = Recorder::new(node.caller(), capture, machine, "private".into())
        .record(&first_batch())
        .await
        .unwrap();
    let docs = &originals.worktrees["/repo"].docs;
    let worktree = doc(docs.worktree.as_deref().unwrap()).unwrap();
    let header = read_datum(node, &worktree, work::Worktree::ID, "main").await;
    [
        worktree,
        doc(docs.clone.as_deref().unwrap()).unwrap(),
        doc(docs.repo.as_deref().unwrap()).unwrap(),
        doc(header["opLogs"][0]["doc"].as_str().unwrap()).unwrap(),
        doc(originals.session.as_deref().unwrap()).unwrap(),
    ]
}

/// The node's capture drawer and the operator's actor URL (`gitClone.machine`), as the CLI finds
/// them: a drawer the operator's realm owns, and the actor a minted handle is bound to.
pub(super) async fn capture_drawer(
    node: &TestNode,
) -> (big_cabinet_core::drawer::node::DrawerId, ActorUrl) {
    let DrawerHandle { drawer } = node
        .caller()
        .call(CreateDrawer {
            command: super::command(&Uuid7::new().to_string()),
            capability: None,
            accepts: None,
        })
        .await
        .unwrap();
    let operator = node
        .caller()
        .call(MintDocCapability {
            capability: None,
            scope: DocScope::default(),
            rights: Rights::USE,
            subject: None,
        })
        .await
        .unwrap()
        .subject
        .expect("the operator's handle has an actor");
    let machine: ActorUrl = node
        .caller()
        .call(ResolveActor { actor_id: operator })
        .await
        .unwrap()
        .url
        .parse()
        .unwrap();
    (drawer, machine)
}

/// The accepted value of `tag/slot` in `doc`, read as the operator.
pub(super) async fn read_datum(node: &TestNode, doc: &DocId, tag: &str, slot: &str) -> Value {
    let key = DatumKey::from_text(tag, slot).unwrap();
    let capability = node
        .caller()
        .call(MintDocCapability {
            capability: None,
            scope: DocScope {
                read: DocScope::read_all([doc.clone()]),
                ..DocScope::default()
            },
            rights: Rights::USE,
            subject: None,
        })
        .await
        .unwrap()
        .capability_id;
    let mut read = node
        .caller()
        .call(ReadDatums {
            capability,
            doc_id: doc.clone(),
            at: At::Current,
            datums: Some([key.clone()].into()),
            optimistic: false,
        })
        .await
        .unwrap();
    match read.datums.remove(&key).unwrap() {
        DatumRead::Accepted { value, .. } => value,
        other => panic!("{tag}/{slot} in {doc} is not accepted: {other:?}"),
    }
}

fn batch(value: Value) -> Batch {
    serde_json::from_value(value).unwrap()
}

pub(super) fn doc(text: &str) -> Result<DocId, String> {
    text.parse::<DocId>().map_err(|error| error.to_string())
}

/// A session with one turn holding the tool call `t1`, and a worktree whose first op is that
/// call's edit, beside a commit and a ref.
pub(super) fn first_batch() -> Batch {
    batch(json!({
        "session": {
            "sessionId": "s1",
            "imported": {
                "session": {"harness": "acp", "sessionId": "s1", "cwd": "/repo"},
                "turns": {
                    "turn-1": {
                        "seq": 0, "at": "2026-12-13T10:00:00Z",
                        "messages": [
                            {"id": "m1", "seq": 0, "at": "2026-12-13T10:00:00Z",
                             "kind": "userMessage", "text": "edit a.txt"}
                        ],
                        "toolCalls": [
                            {"id": "t1", "seq": 0, "title": "edit a.txt",
                             "kind": "edit", "status": "completed"}
                        ]
                    }
                }
            },
            "subagents": []
        },
        "worktrees": [{
            "identity": {
                "root": "/repo", "clonePath": "/repo/.git",
                "cloneId": "clone-1", "worktreeId": "worktree-1",
                "remotes": ["git@example.com:org/repo.git"],
                "roots": ["1111111111111111111111111111111111111111"]
            },
            "docs": {},
            "nextSeq": 0,
            "ops": [{
                "at": "2026-12-13T10:00:01Z", "kind": "edit",
                "cause": {"turn": "turn-1", "toolUseId": "t1"},
                "changes": [
                    {"path": "a.txt", "kind": "modified",
                     "blob": "2222222222222222222222222222222222222222"}
                ]
            }],
            "commits": {
                "1111111111111111111111111111111111111111": {
                    "parents": [],
                    "author": {"name": "Ada", "email": "ada@example.com", "at": "2026-12-13T09:00:00Z"},
                    "committer": {"name": "Ada", "email": "ada@example.com", "at": "2026-12-13T09:00:00Z"},
                    "message": "first", "files": [{"path": "a.txt", "status": "added"}]
                }
            },
            "refs": {"refs/heads/main": {"target": "1111111111111111111111111111111111111111"}},
            "reflogGap": false
        }],
        "uncausedToolCalls": 0
    }))
}

#[tokio::test]
async fn a_batch_becomes_the_work_datums_and_a_replay_writes_nothing_new() {
    let node = installed().await;
    let (drawer, machine) = capture_drawer(&node).await;
    let batch = first_batch();

    let recorded = Recorder::new(node.caller(), drawer, machine.clone(), "base-1".into())
        .record(&batch)
        .await
        .unwrap();
    let session = doc(recorded.session.as_deref().unwrap()).unwrap();
    let worktree = recorded.worktrees.get("/repo").unwrap();
    assert_eq!(worktree.next_seq, 1);
    let worktree_doc = doc(worktree.docs.worktree.as_deref().unwrap()).unwrap();
    let clone_doc = doc(worktree.docs.clone.as_deref().unwrap()).unwrap();
    let repo_doc = doc(worktree.docs.repo.as_deref().unwrap()).unwrap();

    // The session holds the turn; the worktree datum lists one op log; the op is caused by the
    // call, named as a location in the session's turn.
    let turn = read_datum(&node, &session, work::PromptTurn::ID, "turn-1").await;
    assert_eq!(turn["toolCalls"][0]["id"], "t1");
    let datum = read_datum(&node, &worktree_doc, work::Worktree::ID, "main").await;
    let logs = datum["opLogs"].as_array().unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0]["from"], 0);
    let log_doc = doc(logs[0]["doc"].as_str().unwrap()).unwrap();
    let op = read_datum(&node, &log_doc, work::WorktreeOp::ID, "0").await;
    assert_eq!(
        op["files"]["a.txt"],
        "2222222222222222222222222222222222222222"
    );
    let cause = &op["cause"];
    assert!(cause.is_string(), "the op names its cause: {op}");
    let cause_text = cause.as_str().unwrap();
    assert!(
        cause_text.contains(&session.to_string()) && cause_text.contains("turn-1"),
        "the cause points at the session's turn: {cause}"
    );
    // The commit is in the repository document, the ref in the clone's.
    let commit = read_datum(
        &node,
        &repo_doc,
        work::GitCommit::ID,
        "1111111111111111111111111111111111111111",
    )
    .await;
    assert_eq!(commit["message"], "first");
    let reference = read_datum(
        &node,
        &clone_doc,
        work::GitRef::ID,
        "clone-1/refs/heads/main",
    )
    .await;
    assert_eq!(
        reference["target"],
        "1111111111111111111111111111111111111111"
    );

    // The same batch under the same command base replays: the same documents, no new ones.
    let again = Recorder::new(node.caller(), drawer, machine, "base-1".into())
        .record(&batch)
        .await
        .unwrap();
    assert_eq!(again, recorded);
    let listed = node
        .caller()
        .call(ListDrawers { capability: None })
        .await
        .unwrap();
    let view: &DrawerView = listed.drawers.iter().find(|v| v.drawer == drawer).unwrap();
    // session, repo, clone, worktree, one op log: five documents, still.
    assert_eq!(view.docs.len(), 5, "{:?}", view.docs);
}

#[tokio::test]
async fn recent_crosses_log_boundary() {
    let node = installed().await;
    let (drawer, machine) = capture_drawer(&node).await;
    let mut first = first_batch();
    first
        .session
        .imported
        .turns
        .get_mut("turn-1")
        .unwrap()
        .tool_calls[0]
        .output = Some("private output not for inventory".into());
    let mut other = first.worktrees[0].clone();
    other.identity.root = "/other".into();
    other.identity.worktree_id = "worktree-2".into();
    other.ops[0].at = "2026-12-13T09:00:00Z".parse().unwrap();
    let op = first.worktrees[0].ops[0].clone();
    first.worktrees[0].ops.resize(257, op);
    first.worktrees[0].ops[255].at = "2026-12-13T10:00:02Z".parse().unwrap();
    first.worktrees[0].ops[256].at = "2026-12-13T10:00:03Z".parse().unwrap();
    first.worktrees.push(other);
    let recorded = Recorder::new(node.caller(), drawer, machine.clone(), "recent-1".into())
        .record(&first)
        .await
        .unwrap();
    let native = crate::Native::new(node.caller());
    let recent = |rows| serde_json::to_value(rows).unwrap();
    let selectors = |rows: &Value| {
        rows.as_array()
            .unwrap()
            .iter()
            .filter_map(|row| row["selector"].as_str().map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let rows = recent(native.recent(drawer, 3).await.unwrap());
    assert_eq!(
        selectors(&rows),
        ["worktree-1:256", "worktree-1:255", "worktree-1:254"]
    );
    assert_eq!(rows[3]["harness"], "acp");
    assert!(
        !rows
            .to_string()
            .contains("private output not for inventory")
    );
    assert_eq!(
        selectors(&recent(native.recent(drawer, 100).await.unwrap())).len(),
        100
    );

    first.session.imported = Default::default();
    first.worktrees.truncate(1);
    let wt = &mut first.worktrees[0];
    wt.docs = recorded.worktrees["/repo"].docs.clone();
    wt.next_seq = 257;
    wt.ops.truncate(1);
    wt.ops[0].cause = None;
    wt.ops[0].at = "2026-12-13T10:00:04Z".parse().unwrap();
    let worktree_doc = doc(wt.docs.worktree.as_deref().unwrap()).unwrap();
    Recorder::new(node.caller(), drawer, machine, "recent-2".into())
        .record(&first)
        .await
        .unwrap();
    let rows = recent(native.recent(drawer, 3).await.unwrap());
    assert_eq!(
        selectors(&rows),
        ["worktree-1:257", "worktree-1:256", "worktree-1:255"]
    );

    let window = native
        .read_ops(drawer, &worktree_doc, "worktree-1", 255..258)
        .await
        .unwrap();
    assert_eq!(
        window
            .iter()
            .map(|op| op.at.to_string())
            .collect::<Vec<_>>(),
        [
            "2026-12-13T10:00:02Z",
            "2026-12-13T10:00:03Z",
            "2026-12-13T10:00:04Z"
        ]
    );
    assert!(
        native
            .read_ops(drawer, &worktree_doc, "worktree-1", 257..259)
            .await
            .is_err()
    );

    // A worktree record cannot turn a pointer into authority over another drawer's log.
    let key = DatumKey::from_text(work::Worktree::ID, "main").unwrap();
    let mut worktree = read_datum(&node, &worktree_doc, work::Worktree::ID, "main").await;
    let (elsewhere, machine) = capture_drawer(&node).await;
    let foreign = Recorder::new(node.caller(), elsewhere, machine, "outside".into())
        .record(&first_batch())
        .await
        .unwrap();
    let foreign_doc = doc(foreign.worktrees["/repo"].docs.worktree.as_deref().unwrap()).unwrap();
    let foreign = read_datum(&node, &foreign_doc, work::Worktree::ID, "main").await;
    worktree["opLogs"][1]["doc"] = foreign["opLogs"][0]["doc"].clone();
    let capability = node
        .caller()
        .call(MintDocCapability {
            capability: None,
            scope: DocScope {
                write: DocScope::read_all([worktree_doc.clone()]),
                ..DocScope::default()
            },
            rights: Rights::USE,
            subject: None,
        })
        .await
        .unwrap()
        .capability_id;
    node.caller()
        .call(big_cabinet_core::doc::WriteDatums {
            capability,
            command: None,
            drawer,
            doc_id: worktree_doc.clone(),
            mode: big_cabinet_core::doc::WriteMode::AtCurrent,
            set: [(key, worktree)].into(),
            remove: Default::default(),
        })
        .await
        .unwrap();
    for denied in [
        native.recent(drawer, 3).await.map(|_| ()),
        native
            .read_ops(drawer, &worktree_doc, "worktree-1", 255..257)
            .await
            .map(|_| ()),
    ] {
        assert!(
            matches!(
                denied,
                Err(crate::Error::Intxt(
                    intxt_core::client::IntxtError::Cabinet(service_core_rs::ClientError::Method(
                        big_cabinet_core::doc::DocsError::Denied
                    ))
                ))
            ),
            "{denied:?}"
        );
    }
}

#[tokio::test]
async fn a_continuation_appends_to_the_op_log() {
    let node = installed().await;
    let (drawer, machine) = capture_drawer(&node).await;
    let first = Recorder::new(node.caller(), drawer, machine.clone(), "base-1".into())
        .record(&first_batch())
        .await
        .unwrap();
    let worktree = first.worktrees.get("/repo").unwrap();

    // The next invocation carries the documents the first answered and the next sequence number.
    let mut second = first_batch();
    second.session.doc = first.session.clone();
    second.session.imported.turns.clear();
    second.session.imported.session = None;
    let wt = &mut second.worktrees[0];
    wt.docs = worktree.docs.clone();
    wt.next_seq = worktree.next_seq;
    wt.ops = vec![
        serde_json::from_value(json!({
            "at": "2026-12-13T10:05:00Z", "kind": "edit",
            "changes": [{"path": "b.txt", "kind": "added",
                         "blob": "3333333333333333333333333333333333333333"}]
        }))
        .unwrap(),
    ];
    wt.commits.clear();
    wt.refs.clear();

    let recorded = Recorder::new(node.caller(), drawer, machine, "base-2".into())
        .record(&second)
        .await
        .unwrap();
    let worktree = recorded.worktrees.get("/repo").unwrap();
    assert_eq!(worktree.next_seq, 2);
    assert_eq!(worktree.docs, first.worktrees.get("/repo").unwrap().docs);
    let worktree_doc = doc(worktree.docs.worktree.as_deref().unwrap()).unwrap();
    let datum = read_datum(&node, &worktree_doc, work::Worktree::ID, "main").await;
    let logs = datum["opLogs"].as_array().unwrap();
    assert_eq!(logs.len(), 1, "both ops share the first log: {datum}");
    let log_doc = doc(logs[0]["doc"].as_str().unwrap()).unwrap();
    let op = read_datum(&node, &log_doc, work::WorktreeOp::ID, "1").await;
    assert_eq!(
        op["files"]["b.txt"],
        "3333333333333333333333333333333333333333"
    );
    assert!(
        op["cause"].is_null(),
        "an edit outside any window has no cause"
    );
}

/// An op recorded without its cause (the transcript had not shown the call yet) is given one by a
/// later batch's backfill, rewritten in its log.
#[tokio::test]
async fn a_backfill_sets_the_cause_on_an_op_recorded_without_one() {
    let node = installed().await;
    let (drawer, machine) = capture_drawer(&node).await;

    // The first batch's op has no turn in its cause, and the session has no turn yet.
    let mut first = first_batch();
    first.session.imported.turns.clear();
    first.worktrees[0].ops[0].cause = Some(intxt_core::capture::Cause {
        agent_id: None,
        turn: None,
        tool_use_id: "t1".into(),
        extra: Default::default(),
    });
    let recorded = Recorder::new(node.caller(), drawer, machine.clone(), "base-1".into())
        .record(&first)
        .await
        .unwrap();
    let worktree = recorded.worktrees.get("/repo").unwrap();
    let worktree_doc = doc(worktree.docs.worktree.as_deref().unwrap()).unwrap();
    let datum = read_datum(&node, &worktree_doc, work::Worktree::ID, "main").await;
    let log_doc = doc(datum["opLogs"][0]["doc"].as_str().unwrap()).unwrap();
    let op = read_datum(&node, &log_doc, work::WorktreeOp::ID, "0").await;
    assert!(op["cause"].is_null(), "recorded without a cause: {op}");

    // The next batch shows the turn and backfills the cause of op 0.
    let mut second = first_batch();
    second.session.doc = recorded.session.clone();
    let wt = &mut second.worktrees[0];
    wt.docs = worktree.docs.clone();
    wt.next_seq = worktree.next_seq;
    wt.ops.clear();
    wt.commits.clear();
    wt.refs.clear();
    wt.cause_backfills = vec![intxt_core::capture::CauseBackfill {
        seq: 0,
        cause: intxt_core::capture::Cause {
            agent_id: None,
            turn: Some("turn-1".into()),
            tool_use_id: "t1".into(),
            extra: Default::default(),
        },
        extra: Default::default(),
    }];
    let recorded = Recorder::new(node.caller(), drawer, machine, "base-2".into())
        .record(&second)
        .await
        .unwrap();
    assert_eq!(recorded.worktrees.get("/repo").unwrap().next_seq, 1);
    let op = read_datum(&node, &log_doc, work::WorktreeOp::ID, "0").await;
    assert!(op["cause"].is_string(), "the backfill set the cause: {op}");
}
