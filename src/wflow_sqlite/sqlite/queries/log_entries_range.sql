-- name: log_entries_range :many
-- param: partition_incarnation i64
-- param: from_lsn i64
-- param: limit i64
-- returns: lsn i64, bytes Vec<u8>
SELECT lsn
     , bytes
  FROM wflow_log_entries
 WHERE partition_incarnation = :partition_incarnation
   AND lsn >= :from_lsn
 ORDER BY lsn ASC
 LIMIT :limit
