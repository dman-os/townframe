-- name: log_meta_upsert :exec
-- param: partition_incarnation i64
-- param: authority_epoch i64
-- param: frontier_lsn i64
-- param: archived_lsn i64
-- param: trimmed_lsn i64
INSERT INTO wflow_log_meta (
      partition_incarnation
    , authority_epoch
    , frontier_lsn
    , archived_lsn
    , trimmed_lsn
)
VALUES (
      :partition_incarnation
    , :authority_epoch
    , :frontier_lsn
    , :archived_lsn
    , :trimmed_lsn
)
ON CONFLICT (partition_incarnation) DO UPDATE
   SET authority_epoch = excluded.authority_epoch
     , frontier_lsn    = excluded.frontier_lsn
     , archived_lsn    = excluded.archived_lsn
     , trimmed_lsn     = excluded.trimmed_lsn
