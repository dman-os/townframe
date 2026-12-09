-- name: log_meta_get :optional
-- param: partition_incarnation i64
-- returns: authority_epoch i64, frontier_lsn i64, archived_lsn i64, trimmed_lsn i64
SELECT authority_epoch
     , frontier_lsn
     , archived_lsn
     , trimmed_lsn
  FROM wflow_log_meta
 WHERE partition_incarnation = :partition_incarnation
