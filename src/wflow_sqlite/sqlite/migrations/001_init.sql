-- wflow domain stores: append-only log, decoupled snapshot blobs + pointer, and rebuildable
-- materialized read model. All three table families are independent so embedders can keep them in
-- one database (atomic single-DB commits) or separate databases/backends.

-- =============================================================================
-- LogStore: append-only ground truth + monotonic fencing epoch
-- =============================================================================

CREATE TABLE wflow_log_meta (
      partition_incarnation INTEGER PRIMARY KEY
    , authority_epoch       INTEGER NOT NULL
    , frontier_lsn          INTEGER NOT NULL
    , archived_lsn          INTEGER NOT NULL
    , trimmed_lsn           INTEGER NOT NULL
) STRICT;

CREATE TABLE wflow_log_entries (
      partition_incarnation INTEGER NOT NULL
    , lsn                   INTEGER NOT NULL
    , bytes                 BLOB NOT NULL
    , PRIMARY KEY (partition_incarnation, lsn)
) STRICT;

-- =============================================================================
-- SnapStore: decoupled snapshot blobs + monotonic CAS pointer
-- =============================================================================

CREATE TABLE wflow_snap_meta (
      partition_incarnation INTEGER PRIMARY KEY
    , next_id               INTEGER NOT NULL
) STRICT;

CREATE TABLE wflow_snap_blobs (
      partition_incarnation INTEGER NOT NULL
    , snap_ref              TEXT NOT NULL
    , cut_lsn               INTEGER NOT NULL
    , bytes                 BLOB NOT NULL
    , PRIMARY KEY (partition_incarnation, snap_ref)
) STRICT;

CREATE INDEX idx_wflow_snap_blobs_cut
    ON wflow_snap_blobs (partition_incarnation, cut_lsn, snap_ref);

CREATE TABLE wflow_snap_pointers (
      partition_incarnation INTEGER PRIMARY KEY
    , cut_lsn               INTEGER NOT NULL
    , snap_ref              TEXT NOT NULL
) STRICT;

-- =============================================================================
-- MaterializedStore: rebuildable indexed read model + observation stream
-- =============================================================================

CREATE TABLE wflow_mat_meta (
      partition_incarnation INTEGER PRIMARY KEY
    , applied_lsn           INTEGER NOT NULL
    , next_incarnation      INTEGER NOT NULL
    , rev                   INTEGER NOT NULL
) STRICT;

CREATE TABLE wflow_mat_jobs (
      partition_incarnation INTEGER NOT NULL
    , job_key               TEXT NOT NULL
    , wflow_key             TEXT NOT NULL
    , target_pin            TEXT
    , job_json              TEXT NOT NULL
    , PRIMARY KEY (partition_incarnation, job_key)
) STRICT;

CREATE INDEX idx_wflow_mat_jobs_pin
    ON wflow_mat_jobs (partition_incarnation, wflow_key, target_pin);

CREATE TABLE wflow_mat_receipts (
      partition_incarnation INTEGER NOT NULL
    , job_key               TEXT NOT NULL
    , retained_until_ms     INTEGER NOT NULL
    , receipt_json          TEXT NOT NULL
    , PRIMARY KEY (partition_incarnation, job_key)
) STRICT;

CREATE INDEX idx_wflow_mat_receipts_expiry
    ON wflow_mat_receipts (partition_incarnation, retained_until_ms, job_key);

-- kind: 0 = Timer, 1 = Retry (matches DurableDeadline's derived Ord)
CREATE TABLE wflow_mat_deadlines (
      partition_incarnation INTEGER NOT NULL
    , job_key               TEXT NOT NULL
    , kind                  INTEGER NOT NULL
    , step_index            INTEGER NOT NULL
    , fire_at_ms            INTEGER NOT NULL
    , PRIMARY KEY (partition_incarnation, job_key)
) STRICT;

CREATE INDEX idx_wflow_mat_deadlines_due
    ON wflow_mat_deadlines (partition_incarnation, fire_at_ms, kind, job_key, step_index);

-- kind: 0 = JobUpdated, 1 = ReceiptSettled, 2 = ReceiptPruned, 3 = SnapshotReset
CREATE TABLE wflow_mat_watch (
      partition_incarnation INTEGER NOT NULL
    , rev                   INTEGER NOT NULL
    , lsn                   INTEGER NOT NULL
    , job_key               TEXT NOT NULL
    , kind                  INTEGER NOT NULL
    , PRIMARY KEY (partition_incarnation, rev)
) STRICT;
