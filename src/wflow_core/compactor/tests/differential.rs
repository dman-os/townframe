//! Differential proptest comparing [`CompactorMachine`] against [`Oracle`].

use proptest::prelude::*;

use super::super::oracle::Oracle;
use super::*;

#[derive(Debug, Clone)]
enum Op {
    Append(u8),
    RequestFlush,
    Poll,
    UploadOk { cut_offset: i8 },
    UploadFail { cut_offset: i8 },
    CommitOk { cut_offset: i8 },
    CommitFail { cut_offset: i8 },
    TrimOk { advance: u8 },
    TrimFail,
    AdvanceTime(u8),
}

fn any_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (1u8..=4).prop_map(Op::Append),
        Just(Op::RequestFlush),
        Just(Op::Poll),
        (-1i8..=1).prop_map(|cut_offset| Op::UploadOk { cut_offset }),
        (-1i8..=1).prop_map(|cut_offset| Op::UploadFail { cut_offset }),
        (-1i8..=1).prop_map(|cut_offset| Op::CommitOk { cut_offset }),
        (-1i8..=1).prop_map(|cut_offset| Op::CommitFail { cut_offset }),
        (1u8..=4).prop_map(|advance| Op::TrimOk { advance }),
        Just(Op::TrimFail),
        (0u8..80).prop_map(Op::AdvanceTime),
    ]
}

fn target_cut(base: Lsn, offset: i8) -> Lsn {
    if offset < 0 {
        base.saturating_sub(u64::from(offset.unsigned_abs()))
    } else {
        base.saturating_add(u64::from(offset as u8))
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn machine_matches_oracle(ops in prop::collection::vec(any_op(), 1..80)) {
        let cfg = CompactorConfig {
            snapshot_every_transitions: 3,
            snapshot_max_dirty_age_ms: 40,
            trim_page_size: 2,
            retry_initial_backoff_ms: 10,
            retry_max_backoff_ms: 80,
        };
        let mut m = CompactorMachine::new(cfg, 0, 0, 0);
        let mut o = Oracle::new(cfg, 0, 0, 0);
        let mut mono_ms = 10u64;
        let mut ref_seq = 0u64;

        for op in ops {
            let active_cut = match m.snap_phase() {
                SnapPhase::Uploading { cut_lsn } | SnapPhase::CommittingPointer { cut_lsn, .. } => *cut_lsn,
                SnapPhase::Idle => m.frontier_lsn(),
            };
            match op {
                Op::Append(delta) => {
                    let next_lsn = m.frontier_lsn() + u64::from(delta);
                    m.on_durable_append(next_lsn, mono_ms);
                    o.on_durable_append(next_lsn, mono_ms);
                }
                Op::RequestFlush => {
                    m.request_final_snapshot();
                    o.request_final_snapshot();
                }
                Op::Poll => {
                    prop_assert_eq!(m.poll(mono_ms), o.poll(mono_ms));
                }
                Op::UploadOk { cut_offset } => {
                    ref_seq += 1;
                    let cut = target_cut(active_cut, cut_offset);
                    let r = format!("snap-{ref_seq}");
                    prop_assert_eq!(
                        m.on_snapshot_uploaded(cut, r.clone()),
                        o.on_snapshot_uploaded(cut, r)
                    );
                }
                Op::UploadFail { cut_offset } => {
                    let cut = target_cut(active_cut, cut_offset);
                    m.on_snapshot_upload_failed(cut, mono_ms);
                    o.on_snapshot_upload_failed(cut, mono_ms);
                }
                Op::CommitOk { cut_offset } => {
                    let cut = target_cut(active_cut, cut_offset);
                    prop_assert_eq!(
                        m.on_pointer_committed(cut, mono_ms),
                        o.on_pointer_committed(cut, mono_ms)
                    );
                }
                Op::CommitFail { cut_offset } => {
                    let cut = target_cut(active_cut, cut_offset);
                    m.on_pointer_commit_failed(cut, mono_ms);
                    o.on_pointer_commit_failed(cut, mono_ms);
                }
                Op::TrimOk { advance } => {
                    let target = m.trimmed_lsn() + u64::from(advance);
                    m.on_trim_completed(target);
                    o.on_trim_completed(target);
                }
                Op::TrimFail => {
                    m.on_trim_failed(mono_ms);
                    o.on_trim_failed(mono_ms);
                }
                Op::AdvanceTime(dt) => mono_ms += u64::from(dt),
            }

            prop_assert!(m.trimmed_lsn() <= m.archived_lsn());
            prop_assert!(m.archived_lsn() <= m.frontier_lsn());
            prop_assert_eq!(m.frontier_lsn(), o.frontier_lsn());
            prop_assert_eq!(m.archived_lsn(), o.archived_lsn());
            prop_assert_eq!(m.trimmed_lsn(), o.trimmed_lsn());
            prop_assert_eq!(m.snap_phase(), o.snap_phase());
            prop_assert_eq!(m.trim_in_flight(), o.trim_in_flight());
            prop_assert_eq!(m.next_mono_deadline_ms(), o.next_mono_deadline_ms());
        }
    }
}
