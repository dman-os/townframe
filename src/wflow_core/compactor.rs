//! Decoupled snapshot & log-trim compaction machine, sans-IO.
//!
//! Coordinates `SnapStore::put_snapshot -> SnapStore::commit_pointer -> SnapStore::gc_older_than`
//! alongside bounded `LogStore::trim_through` paging, ensuring un-snapshotted log entries are
//! never trimmed and transient storage errors back off without spinning.
//!
//! # Laws
//!
//! 1. **Monotonic durability ordering (`trimmed_lsn <= archived_lsn <= frontier_lsn`).** `TrimLog`
//!    is never issued with `through_lsn > archived_lsn`.
//! 2. **Pointer commit strictly follows upload.** `CommitPointer { cut_lsn, snap_ref }` is only
//!    emitted after `on_snapshot_uploaded(cut_lsn, snap_ref)`. Failed uploads or failed pointer
//!    commits never advance `archived_lsn`.
//! 3. **GC never deletes the active snapshot.** `GcSnapshotsOlderThan` is only emitted upon
//!    pointer commit, with `cut_lsn == archived_lsn`.
//! 4. **Single in-flight snapshot and trim.** Repeated `poll` calls never start a second
//!    concurrent snapshot or trim.
//! 5. **Threshold, age, and flush triggers.** An idle snapshot starts iff `frontier_lsn >
//!    archived_lsn` and (`flush_requested`, or dirty count `>= snapshot_every_transitions`, or
//!    dirty age `>= snapshot_max_dirty_age_ms`) and snapshot backoff has elapsed.
//! 6. **Non-spinning exponential backoff.** Upload, pointer-commit, and trim failures arm capped
//!    exponential backoff; success resets the failure counter to `0`.
//! 7. **Concurrent appends remain dirty.** Appends arriving while a snapshot is in flight leave
//!    `frontier_lsn > archived_lsn` after commit, keeping dirty tracking active for the suffix.
//! 8. **Stale completions are ignored.** Completions with a mismatched `cut_lsn` or when no call
//!    is in flight are no-ops.

use crate::partition::Lsn;

#[cfg(test)]
mod oracle;
#[cfg(test)]
mod tests;

/// Configuration for [`CompactorMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactorConfig {
    pub snapshot_every_transitions: u64,
    pub snapshot_max_dirty_age_ms: u64,
    pub trim_page_size: usize,
    pub retry_initial_backoff_ms: u64,
    pub retry_max_backoff_ms: u64,
}

impl CompactorConfig {
    pub const fn bounded_default() -> Self {
        Self {
            snapshot_every_transitions: 100,
            snapshot_max_dirty_age_ms: 60_000,
            trim_page_size: 256,
            retry_initial_backoff_ms: 250,
            retry_max_backoff_ms: 30_000,
        }
    }

    pub fn backoff_ms(&self, streak: u32) -> u64 {
        if self.retry_initial_backoff_ms == 0 || self.retry_max_backoff_ms == 0 {
            return 0;
        }
        let shift = streak.saturating_sub(1).min(30);
        self.retry_initial_backoff_ms
            .saturating_mul(1u64 << shift)
            .min(self.retry_max_backoff_ms)
    }
}

/// Snapshot pipeline phase inside [`CompactorMachine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapPhase {
    Idle,
    Uploading { cut_lsn: Lsn },
    CommittingPointer { cut_lsn: Lsn, snap_ref: String },
}

/// Side-effect commands emitted by [`CompactorMachine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactorAction {
    UploadSnapshot { cut_lsn: Lsn },
    CommitPointer { cut_lsn: Lsn, snap_ref: String },
    GcSnapshotsOlderThan { cut_lsn: Lsn },
    TrimLog { through_lsn: Lsn, page_size: usize },
}

/// Sans-IO snapshot and log-trimming compactor.
#[derive(Debug, Clone)]
pub struct CompactorMachine {
    config: CompactorConfig,
    frontier_lsn: Lsn,
    archived_lsn: Lsn,
    trimmed_lsn: Lsn,
    first_dirty_at_ms: Option<u64>,
    snap_phase: SnapPhase,
    trim_in_flight: Option<Lsn>,
    snap_failures: u32,
    snap_backoff_until_ms: Option<u64>,
    trim_failures: u32,
    trim_backoff_until_ms: Option<u64>,
    flush_requested: bool,
}

impl CompactorMachine {
    pub fn new(
        config: CompactorConfig,
        frontier_lsn: Lsn,
        archived_lsn: Lsn,
        trimmed_lsn: Lsn,
    ) -> Self {
        assert!(
            trimmed_lsn <= archived_lsn && archived_lsn <= frontier_lsn,
            "compactor LSN invariant violated: trimmed={trimmed_lsn}, archived={archived_lsn}, frontier={frontier_lsn}"
        );
        assert!(config.trim_page_size > 0, "trim_page_size must be > 0");
        Self {
            config,
            frontier_lsn,
            archived_lsn,
            trimmed_lsn,
            first_dirty_at_ms: None,
            snap_phase: SnapPhase::Idle,
            trim_in_flight: None,
            snap_failures: 0,
            snap_backoff_until_ms: None,
            trim_failures: 0,
            trim_backoff_until_ms: None,
            flush_requested: false,
        }
    }

    pub fn config(&self) -> CompactorConfig {
        self.config
    }

    pub fn frontier_lsn(&self) -> Lsn {
        self.frontier_lsn
    }

    pub fn archived_lsn(&self) -> Lsn {
        self.archived_lsn
    }

    pub fn trimmed_lsn(&self) -> Lsn {
        self.trimmed_lsn
    }

    pub fn snap_phase(&self) -> &SnapPhase {
        &self.snap_phase
    }

    pub fn trim_in_flight(&self) -> Option<Lsn> {
        self.trim_in_flight
    }

    pub fn dirty_transitions(&self) -> u64 {
        self.frontier_lsn.saturating_sub(self.archived_lsn)
    }

    pub fn flush_requested(&self) -> bool {
        self.flush_requested
    }

    /// Record that `lsn` was durably appended to `LogStore` at monotonic time `mono_ms`.
    pub fn on_durable_append(&mut self, lsn: Lsn, mono_ms: u64) {
        if lsn > self.frontier_lsn {
            self.frontier_lsn = lsn;
        }
        if self.frontier_lsn > self.archived_lsn && self.first_dirty_at_ms.is_none() {
            self.first_dirty_at_ms = Some(mono_ms);
        }
    }

    /// Request an immediate snapshot of everything up to `frontier_lsn` (e.g. graceful shutdown).
    pub fn request_final_snapshot(&mut self) {
        if self.frontier_lsn > self.archived_lsn {
            self.flush_requested = true;
        }
    }

    /// Poll for any snapshot upload or log trim action eligible at monotonic time `mono_ms`.
    pub fn poll(&mut self, mono_ms: u64) -> Vec<CompactorAction> {
        let mut actions = Vec::new();
        let dirty = self.dirty_transitions();
        if dirty > 0 && self.first_dirty_at_ms.is_none() {
            self.first_dirty_at_ms = Some(mono_ms);
        }

        if self.snap_phase == SnapPhase::Idle && dirty > 0 {
            let backoff_clear = self
                .snap_backoff_until_ms
                .is_none_or(|until| mono_ms >= until);
            let age_due = self.first_dirty_at_ms.is_some_and(|start| {
                mono_ms.saturating_sub(start) >= self.config.snapshot_max_dirty_age_ms
            });
            let count_due = dirty >= self.config.snapshot_every_transitions;
            if backoff_clear && (self.flush_requested || count_due || age_due) {
                let cut_lsn = self.frontier_lsn;
                self.snap_phase = SnapPhase::Uploading { cut_lsn };
                actions.push(CompactorAction::UploadSnapshot { cut_lsn });
            }
        }

        if self.trim_in_flight.is_none() && self.trimmed_lsn < self.archived_lsn {
            let backoff_clear = self
                .trim_backoff_until_ms
                .is_none_or(|until| mono_ms >= until);
            if backoff_clear {
                let through_lsn = self.archived_lsn;
                self.trim_in_flight = Some(through_lsn);
                actions.push(CompactorAction::TrimLog {
                    through_lsn,
                    page_size: self.config.trim_page_size,
                });
            }
        }

        actions
    }

    pub fn on_snapshot_uploaded(&mut self, cut_lsn: Lsn, snap_ref: String) -> Vec<CompactorAction> {
        if self.snap_phase != (SnapPhase::Uploading { cut_lsn }) {
            return Vec::new();
        }
        self.snap_phase = SnapPhase::CommittingPointer {
            cut_lsn,
            snap_ref: snap_ref.clone(),
        };
        vec![CompactorAction::CommitPointer { cut_lsn, snap_ref }]
    }

    pub fn on_snapshot_upload_failed(&mut self, cut_lsn: Lsn, mono_ms: u64) {
        if self.snap_phase != (SnapPhase::Uploading { cut_lsn }) {
            return;
        }
        self.snap_phase = SnapPhase::Idle;
        self.snap_failures = self.snap_failures.saturating_add(1);
        let delay = self.config.backoff_ms(self.snap_failures);
        self.snap_backoff_until_ms = Some(mono_ms.saturating_add(delay));
    }

    pub fn on_pointer_committed(&mut self, cut_lsn: Lsn, mono_ms: u64) -> Vec<CompactorAction> {
        match &self.snap_phase {
            SnapPhase::CommittingPointer { cut_lsn: c, .. } if *c == cut_lsn => {}
            _ => return Vec::new(),
        }
        self.snap_phase = SnapPhase::Idle;
        self.snap_failures = 0;
        self.snap_backoff_until_ms = None;
        if cut_lsn > self.archived_lsn {
            self.archived_lsn = cut_lsn;
        }
        if self.frontier_lsn <= self.archived_lsn {
            self.first_dirty_at_ms = None;
            self.flush_requested = false;
        } else {
            self.first_dirty_at_ms = Some(mono_ms);
        }
        vec![CompactorAction::GcSnapshotsOlderThan {
            cut_lsn: self.archived_lsn,
        }]
    }

    pub fn on_pointer_commit_failed(&mut self, cut_lsn: Lsn, mono_ms: u64) {
        match &self.snap_phase {
            SnapPhase::CommittingPointer { cut_lsn: c, .. } if *c == cut_lsn => {}
            _ => return,
        }
        self.snap_phase = SnapPhase::Idle;
        self.snap_failures = self.snap_failures.saturating_add(1);
        let delay = self.config.backoff_ms(self.snap_failures);
        self.snap_backoff_until_ms = Some(mono_ms.saturating_add(delay));
    }

    pub fn on_trim_completed(&mut self, new_trimmed_lsn: Lsn) {
        if self.trim_in_flight.is_none() {
            return;
        }
        self.trim_in_flight = None;
        self.trim_failures = 0;
        self.trim_backoff_until_ms = None;
        let clamped = new_trimmed_lsn.min(self.archived_lsn);
        if clamped > self.trimmed_lsn {
            self.trimmed_lsn = clamped;
        }
    }

    pub fn on_trim_failed(&mut self, mono_ms: u64) {
        if self.trim_in_flight.is_none() {
            return;
        }
        self.trim_in_flight = None;
        self.trim_failures = self.trim_failures.saturating_add(1);
        let delay = self.config.backoff_ms(self.trim_failures);
        self.trim_backoff_until_ms = Some(mono_ms.saturating_add(delay));
    }

    /// Earliest monotonic ms at which `poll` can emit work.
    pub fn next_mono_deadline_ms(&self) -> Option<u64> {
        let mut earliest: Option<u64> = None;
        let mut consider = |t: u64| {
            earliest = Some(match earliest {
                Some(cur) => cur.min(t),
                None => t,
            });
        };

        let dirty = self.dirty_transitions();
        if self.snap_phase == SnapPhase::Idle && dirty > 0 {
            if self.flush_requested || dirty >= self.config.snapshot_every_transitions {
                consider(self.snap_backoff_until_ms.unwrap_or(0));
            } else if let Some(start) = self.first_dirty_at_ms {
                let age_at = start.saturating_add(self.config.snapshot_max_dirty_age_ms);
                let due = match self.snap_backoff_until_ms {
                    Some(b) => age_at.max(b),
                    None => age_at,
                };
                consider(due);
            }
        }

        if self.trim_in_flight.is_none() && self.trimmed_lsn < self.archived_lsn {
            consider(self.trim_backoff_until_ms.unwrap_or(0));
        }

        earliest
    }
}
