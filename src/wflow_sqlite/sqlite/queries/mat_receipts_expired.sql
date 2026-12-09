-- name: mat_receipts_expired :many
-- param: partition_incarnation i64
-- param: now_ms i64
-- param: limit i64
-- returns: retained_until_ms i64, job_key String
SELECT retained_until_ms
     , job_key
  FROM wflow_mat_receipts
 WHERE partition_incarnation = :partition_incarnation
   AND retained_until_ms <= :now_ms
 ORDER BY retained_until_ms ASC
     , job_key ASC
 LIMIT :limit
