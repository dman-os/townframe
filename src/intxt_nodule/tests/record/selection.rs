use intxt_core::work::OpKind;

use super::*;
use crate::Native;

#[tokio::test]
async fn association_selection_reads_the_exact_recorded_slot() {
    let node = installed().await;
    let (drawer, machine) = capture_drawer(&node).await;
    let mut batch = first_batch();
    let worktree = &mut batch.worktrees[0];
    let mut selected = worktree.ops[0].clone();
    selected.kind = OpKind::Commit;
    selected.git = Some(
        serde_json::from_value(json!({
            "from": "1111111111111111111111111111111111111111",
            "to": "2222222222222222222222222222222222222222",
            "ref": "refs/heads/private",
        }))
        .unwrap(),
    );
    worktree.ops.resize(257, worktree.ops[0].clone());
    worktree.ops[255] = selected;
    Recorder::new(
        node.caller(),
        drawer,
        machine,
        "association-selection".into(),
    )
    .record(&batch)
    .await
    .unwrap();

    let native = Native::new(node.caller());
    let (worktree, op) = native.select_op(drawer, "worktree-1:255").await.unwrap();
    assert_eq!(worktree.id, "worktree-1");
    assert_eq!(worktree.path, "/repo");
    assert_eq!(op.kind, OpKind::Commit);
    assert_eq!(
        op.git.unwrap().to.unwrap(),
        "2222222222222222222222222222222222222222"
    );
    for selector in [
        "worktree:255",
        "worktree-1:0255",
        "worktree-1:257",
        "worktree-2:255",
    ] {
        assert!(
            native.select_op(drawer, selector).await.is_err(),
            "accepted {selector}"
        );
    }
    node.stop().await;
}
