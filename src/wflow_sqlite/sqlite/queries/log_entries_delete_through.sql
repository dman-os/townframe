-- name: log_entries_delete_through :exec
-- param: partition_incarnation i64
-- param: max_lsn i64
DELETE FROM wflow_log_entries
 WHERE partition_incarnation = :partition_incarnation
   AND lsn <= :max_lsn
