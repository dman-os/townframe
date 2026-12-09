-- name: log_entries_has_through :optional
-- param: partition_incarnation i64
-- param: target_lsn i64
-- returns: lsn i64
SELECT lsn
  FROM wflow_log_entries
 WHERE partition_incarnation = :partition_incarnation
   AND lsn <= :target_lsn
 ORDER BY lsn ASC
 LIMIT 1
