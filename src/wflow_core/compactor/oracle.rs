//! Naive reference oracle for [`CompactorMachine`] used by differential tests.

use crate::partition::Lsn;

use super::CompactorAction;
use super::CompactorConfig;
use super::SnapPhase;

#[derive(Debug, Clone)]
pub(super) struct Oracle {
    config: CompactorConfig,
    frontier: Lsn,
    archived: Lsn,
    trimmed: Lsn,
    dirty_since: Option<u64>,
    phase: SnapPhase,
    trim_target: Option<Lsn>,
    snap_streak: u32,
    snap_ready_at: u64,
    trim_streak: u32,
    trim_ready_at: u64,
    flush: bool,
}

impl Oracle {
    pub(super) fn new(config: CompactorConfig, frontier: Lsn, archived: Lsn, trimmed: Lsn) -> Self {
        Self {
            config,
            frontier,
            archived,
            trimmed,
            dirty_since: None,
            phase: SnapPhase::Idle,
            trim_target: None,
            snap_streak: 0,
            snap_ready_at: 0,
            trim_streak: 0,
            trim_ready_at: 0,
            flush: false,
        }
    }

    pub(super) fn on_durable_append(&mut self, lsn: Lsn, mono_ms: u64) {
        self.frontier = self.frontier.max(lsn);
        if self.frontier > self.archived && self.dirty_since.is_none() {
            self.dirty_since = Some(mono_ms);
        }
    }

    pub(super) fn request_final_snapshot(&mut self) {
        if self.frontier > self.archived {
            self.flush = true;
        }
    }

    pub(super) fn poll(&mut self, mono_ms: u64) -> Vec<CompactorAction> {
        let mut out = Vec::new();
        let dirty = self.frontier.saturating_sub(self.archived);
        if dirty > 0 && self.dirty_since.is_none() {
            self.dirty_since = Some(mono_ms);
        }
        if self.phase == SnapPhase::Idle && dirty > 0 && mono_ms >= self.snap_ready_at {
            let count_ok = dirty >= self.config.snapshot_every_transitions;
            let age_ok = self.dirty_since.is_some_and(|s| {
                mono_ms.saturating_sub(s) >= self.config.snapshot_max_dirty_age_ms
            });
            if self.flush || count_ok || age_ok {
                let cut = self.frontier;
                self.phase = SnapPhase::Uploading { cut_lsn: cut };
                out.push(CompactorAction::UploadSnapshot { cut_lsn: cut });
            }
        }
        if self.trim_target.is_none()
            && self.trimmed < self.archived
            && mono_ms >= self.trim_ready_at
        {
            self.trim_target = Some(self.archived);
            out.push(CompactorAction::TrimLog {
                through_lsn: self.archived,
                page_size: self.config.trim_page_size,
            });
        }
        out
    }

    pub(super) fn on_snapshot_uploaded(
        &mut self,
        cut_lsn: Lsn,
        snap_ref: String,
    ) -> Vec<CompactorAction> {
        if self.phase == (SnapPhase::Uploading { cut_lsn }) {
            self.phase = SnapPhase::CommittingPointer {
                cut_lsn,
                snap_ref: snap_ref.clone(),
            };
            vec![CompactorAction::CommitPointer { cut_lsn, snap_ref }]
        } else {
            Vec::new()
        }
    }

    pub(super) fn on_snapshot_upload_failed(&mut self, cut_lsn: Lsn, mono_ms: u64) {
        if self.phase == (SnapPhase::Uploading { cut_lsn }) {
            self.phase = SnapPhase::Idle;
            self.snap_streak = self.snap_streak.saturating_add(1);
            self.snap_ready_at = mono_ms.saturating_add(self.config.backoff_ms(self.snap_streak));
        }
    }

    pub(super) fn on_pointer_committed(
        &mut self,
        cut_lsn: Lsn,
        mono_ms: u64,
    ) -> Vec<CompactorAction> {
        let matched = matches!(
            &self.phase,
            SnapPhase::CommittingPointer { cut_lsn: c, .. } if *c == cut_lsn
        );
        if !matched {
            return Vec::new();
        }
        self.phase = SnapPhase::Idle;
        self.snap_streak = 0;
        self.snap_ready_at = 0;
        self.archived = self.archived.max(cut_lsn);
        if self.frontier <= self.archived {
            self.dirty_since = None;
            self.flush = false;
        } else {
            self.dirty_since = Some(mono_ms);
        }
        vec![CompactorAction::GcSnapshotsOlderThan {
            cut_lsn: self.archived,
        }]
    }

    pub(super) fn on_pointer_commit_failed(&mut self, cut_lsn: Lsn, mono_ms: u64) {
        let matched = matches!(
            &self.phase,
            SnapPhase::CommittingPointer { cut_lsn: c, .. } if *c == cut_lsn
        );
        if !matched {
            return;
        }
        self.phase = SnapPhase::Idle;
        self.snap_streak = self.snap_streak.saturating_add(1);
        self.snap_ready_at = mono_ms.saturating_add(self.config.backoff_ms(self.snap_streak));
    }

    pub(super) fn on_trim_completed(&mut self, new_trimmed_lsn: Lsn) {
        if self.trim_target.is_none() {
            return;
        }
        self.trim_target = None;
        self.trim_streak = 0;
        self.trim_ready_at = 0;
        self.trimmed = self.trimmed.max(new_trimmed_lsn.min(self.archived));
    }

    pub(super) fn on_trim_failed(&mut self, mono_ms: u64) {
        if self.trim_target.is_none() {
            return;
        }
        self.trim_target = None;
        self.trim_streak = self.trim_streak.saturating_add(1);
        self.trim_ready_at = mono_ms.saturating_add(self.config.backoff_ms(self.trim_streak));
    }

    pub(super) fn frontier_lsn(&self) -> Lsn {
        self.frontier
    }

    pub(super) fn archived_lsn(&self) -> Lsn {
        self.archived
    }

    pub(super) fn trimmed_lsn(&self) -> Lsn {
        self.trimmed
    }

    pub(super) fn snap_phase(&self) -> &SnapPhase {
        &self.phase
    }

    pub(super) fn trim_in_flight(&self) -> Option<Lsn> {
        self.trim_target
    }

    pub(super) fn next_mono_deadline_ms(&self) -> Option<u64> {
        let mut cands = Vec::new();
        let dirty = self.frontier.saturating_sub(self.archived);
        if self.phase == SnapPhase::Idle && dirty > 0 {
            if self.flush || dirty >= self.config.snapshot_every_transitions {
                cands.push(self.snap_ready_at);
            } else if let Some(s) = self.dirty_since {
                let age = s.saturating_add(self.config.snapshot_max_dirty_age_ms);
                cands.push(age.max(self.snap_ready_at));
            }
        }
        if self.trim_target.is_none() && self.trimmed < self.archived {
            cands.push(self.trim_ready_at);
        }
        cands.into_iter().min()
    }
}
