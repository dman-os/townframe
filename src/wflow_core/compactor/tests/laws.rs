//! One named test per law of [`CompactorMachine`].

use super::*;

fn cfg() -> CompactorConfig {
    CompactorConfig {
        snapshot_every_transitions: 3,
        snapshot_max_dirty_age_ms: 100,
        trim_page_size: 2,
        retry_initial_backoff_ms: 50,
        retry_max_backoff_ms: 200,
    }
}

#[test]
fn law_1_2_3_4_snapshot_then_pointer_then_gc_then_trim() {
    let mut c = CompactorMachine::new(cfg(), 0, 0, 0);
    c.on_durable_append(1, 10);
    c.on_durable_append(2, 20);
    assert!(c.poll(20).is_empty());

    // Threshold reached at 3 dirty transitions.
    c.on_durable_append(3, 30);
    assert_eq!(
        c.poll(30),
        vec![CompactorAction::UploadSnapshot { cut_lsn: 3 }]
    );
    // Single snapshot in flight: repeated poll emits nothing.
    assert!(c.poll(30).is_empty());
    // Archived LSN has not moved yet, so no trim can start.
    assert_eq!(c.archived_lsn(), 0);

    assert_eq!(
        c.on_snapshot_uploaded(3, "snap-3".into()),
        vec![CompactorAction::CommitPointer {
            cut_lsn: 3,
            snap_ref: "snap-3".into(),
        }]
    );
    assert_eq!(
        c.on_pointer_committed(3, 35),
        vec![CompactorAction::GcSnapshotsOlderThan { cut_lsn: 3 }]
    );
    assert_eq!(c.archived_lsn(), 3);

    // Now trim can start, capped at archived_lsn.
    assert_eq!(
        c.poll(35),
        vec![CompactorAction::TrimLog {
            through_lsn: 3,
            page_size: 2,
        }]
    );
    assert!(c.poll(35).is_empty());
    c.on_trim_completed(2);
    assert_eq!(c.trimmed_lsn(), 2);
    assert_eq!(
        c.poll(35),
        vec![CompactorAction::TrimLog {
            through_lsn: 3,
            page_size: 2,
        }]
    );
    c.on_trim_completed(3);
    assert_eq!(c.trimmed_lsn(), 3);
    assert!(c.poll(35).is_empty());
}

#[test]
fn law_5_age_and_flush_triggers() {
    let mut c = CompactorMachine::new(cfg(), 0, 0, 0);
    c.on_durable_append(1, 100);
    assert_eq!(c.next_mono_deadline_ms(), Some(200));
    assert!(c.poll(199).is_empty());
    assert_eq!(
        c.poll(200),
        vec![CompactorAction::UploadSnapshot { cut_lsn: 1 }]
    );
    c.on_snapshot_uploaded(1, "s1".into());
    c.on_pointer_committed(1, 200);

    // Final snapshot flush triggers immediately even below count and age thresholds.
    c.on_durable_append(2, 210);
    c.request_final_snapshot();
    assert_eq!(
        c.poll(210),
        vec![
            CompactorAction::UploadSnapshot { cut_lsn: 2 },
            CompactorAction::TrimLog {
                through_lsn: 1,
                page_size: 2,
            },
        ]
    );
}

#[test]
fn law_6_non_spinning_exponential_backoff_and_reset() {
    let mut c = CompactorMachine::new(cfg(), 0, 0, 0);
    c.on_durable_append(3, 10);
    assert_eq!(
        c.poll(10),
        vec![CompactorAction::UploadSnapshot { cut_lsn: 3 }]
    );
    // 1st failure: backoff 50ms -> 60
    c.on_snapshot_upload_failed(3, 10);
    assert!(c.poll(59).is_empty());
    assert_eq!(
        c.poll(60),
        vec![CompactorAction::UploadSnapshot { cut_lsn: 3 }]
    );
    // 2nd failure (pointer commit failed): backoff 100ms -> 160
    c.on_snapshot_uploaded(3, "s3".into());
    c.on_pointer_commit_failed(3, 60);
    assert_eq!(c.archived_lsn(), 0);
    assert!(c.poll(159).is_empty());
    assert_eq!(
        c.poll(160),
        vec![CompactorAction::UploadSnapshot { cut_lsn: 3 }]
    );
    c.on_snapshot_uploaded(3, "s3b".into());
    c.on_pointer_committed(3, 160);

    // Trim failure backs off too.
    assert_eq!(
        c.poll(160),
        vec![CompactorAction::TrimLog {
            through_lsn: 3,
            page_size: 2,
        }]
    );
    c.on_trim_failed(160);
    assert!(c.poll(209).is_empty());
    assert_eq!(
        c.poll(210),
        vec![CompactorAction::TrimLog {
            through_lsn: 3,
            page_size: 2,
        }]
    );
}

#[test]
fn law_7_and_8_concurrent_appends_stay_dirty_and_stale_completions_ignored() {
    let mut c = CompactorMachine::new(cfg(), 0, 0, 0);
    c.on_durable_append(3, 10);
    c.request_final_snapshot();
    assert_eq!(
        c.poll(10),
        vec![CompactorAction::UploadSnapshot { cut_lsn: 3 }]
    );
    // Append lands while cut_lsn=3 is uploading.
    c.on_durable_append(4, 15);
    // Stale upload completion is ignored.
    assert!(c.on_snapshot_uploaded(2, "wrong".into()).is_empty());
    assert_eq!(
        c.on_snapshot_uploaded(3, "s3".into()),
        vec![CompactorAction::CommitPointer {
            cut_lsn: 3,
            snap_ref: "s3".into(),
        }]
    );
    // Stale pointer commit is ignored.
    assert!(c.on_pointer_committed(2, 20).is_empty());
    c.on_pointer_committed(3, 20);
    // LSN 4 is still dirty and flush is still requested!
    assert_eq!(c.archived_lsn(), 3);
    assert_eq!(c.dirty_transitions(), 1);
    assert!(c.flush_requested());
    assert_eq!(
        c.poll(20),
        vec![
            CompactorAction::UploadSnapshot { cut_lsn: 4 },
            CompactorAction::TrimLog {
                through_lsn: 3,
                page_size: 2,
            },
        ]
    );
}
