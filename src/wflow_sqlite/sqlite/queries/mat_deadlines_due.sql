-- name: mat_deadlines_due :many
-- param: partition_incarnation i64
-- param: now_ms i64
-- param: limit i64
-- returns: fire_at_ms i64, kind i64, job_key String, step_index i64
SELECT fire_at_ms
     , kind
     , job_key
     , step_index
  FROM wflow_mat_deadlines
 WHERE partition_incarnation = :partition_incarnation
   AND fire_at_ms <= :now_ms
 ORDER BY fire_at_ms ASC
     , kind ASC
     , job_key ASC
     , step_index ASC
 LIMIT :limit
