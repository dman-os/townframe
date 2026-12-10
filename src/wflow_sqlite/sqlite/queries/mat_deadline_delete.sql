-- name: mat_deadline_delete :exec
-- param: partition_incarnation i64
-- param: job_key String
DELETE FROM wflow_mat_deadlines
 WHERE partition_incarnation = :partition_incarnation
   AND job_key = :job_key
